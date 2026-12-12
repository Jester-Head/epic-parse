
CREATE TABLE IF NOT EXISTS sources (
    id   serial PRIMARY KEY,
    name text NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS raw_pages (
    id         bigserial PRIMARY KEY,
    source_id  int NOT NULL REFERENCES sources,
    kind       text NOT NULL,
    url        text NOT NULL,
    status     int NOT NULL,
    body       jsonb,
    fetched_at timestamptz NOT NULL DEFAULT now(),
    parsed_at  timestamptz
);
CREATE INDEX IF NOT EXISTS raw_pages_unparsed ON raw_pages (source_id, kind) WHERE parsed_at IS NULL;
CREATE INDEX IF NOT EXISTS raw_pages_url ON raw_pages (url, fetched_at DESC);
CREATE INDEX IF NOT EXISTS raw_pages_topic_key ON raw_pages ((body->>'id'), (body->>'last_posted_at')) WHERE kind = 'topic';

CREATE TABLE IF NOT EXISTS threads (
    id             bigserial PRIMARY KEY,
    source_id      int NOT NULL REFERENCES sources,
    source_key     text NOT NULL,
    category       text,
    title          text,
    author         text,
    url            text,
    created_at     timestamptz,
    last_posted_at timestamptz,
    post_count     int,
    extra          jsonb NOT NULL DEFAULT '{}',
    first_seen     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (source_id, source_key)
);
CREATE INDEX IF NOT EXISTS threads_category ON threads (category);

CREATE TABLE IF NOT EXISTS posts (
    id          bigserial PRIMARY KEY,
    source_id   int NOT NULL REFERENCES sources,
    source_key  text NOT NULL,
    thread_id   bigint REFERENCES threads,
    parent_id   bigint REFERENCES posts,
    position    int,
    author      text,
    body        text,
    created_at  timestamptz,
    updated_at  timestamptz,
    raw_page_id bigint,
    extra       jsonb NOT NULL DEFAULT '{}',
    body_tsv    tsvector GENERATED ALWAYS AS (to_tsvector('english', coalesce(body, ''))) STORED,
    UNIQUE (source_id, source_key)
);
ALTER TABLE posts DROP CONSTRAINT IF EXISTS posts_raw_page_id_fkey;
CREATE INDEX IF NOT EXISTS posts_thread ON posts (thread_id, position);
CREATE INDEX IF NOT EXISTS posts_created ON posts (created_at);
CREATE INDEX IF NOT EXISTS posts_body_search ON posts USING gin (body_tsv);
CREATE INDEX IF NOT EXISTS posts_extra ON posts USING gin (extra jsonb_path_ops);
CREATE INDEX IF NOT EXISTS posts_parent ON posts (parent_id) WHERE parent_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS imports (
    id          bigserial PRIMARY KEY,
    source_id   int NOT NULL REFERENCES sources,
    path        text NOT NULL,
    kind        text NOT NULL,
    rows        int,
    finished_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (path, kind)
);
ALTER TABLE raw_pages ADD COLUMN IF NOT EXISTS import_id bigint REFERENCES imports;

CREATE OR REPLACE FUNCTION realm_slug(text) RETURNS text
    LANGUAGE sql IMMUTABLE AS $$ SELECT lower(replace(replace(trim($1), '''', ''), ' ', '-')) $$;

CREATE TABLE IF NOT EXISTS mplus_seasons (
    slug         text PRIMARY KEY,
    name         text,
    expansion_id int,
    starts       date,
    ends         date
);

CREATE TABLE IF NOT EXISTS mplus_cutoffs (
    season      text REFERENCES mplus_seasons,
    percentile  numeric,
    min_score   numeric,
    population  int,
    fetched_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (season, percentile)
);

CREATE TABLE IF NOT EXISTS characters (
    id           bigserial PRIMARY KEY,
    region       text NOT NULL DEFAULT 'us',
    realm        text NOT NULL,
    name         text NOT NULL,
    found        boolean,
    class        text,
    spec         text,
    race         text,
    faction      text,
    mplus        jsonb NOT NULL DEFAULT '{}',
    raid         jsonb NOT NULL DEFAULT '{}',
    looked_up_at timestamptz,
    raw_page_id  bigint
);
CREATE UNIQUE INDEX IF NOT EXISTS characters_key ON characters (region, realm, lower(name));

CREATE TABLE IF NOT EXISTS mplus_percentile_points (
    season     text REFERENCES mplus_seasons,
    point      text,
    min_score  numeric,
    fraction   numeric,
    population int,
    PRIMARY KEY (season, point)
);

CREATE TABLE IF NOT EXISTS mplus_cutoff_history (
    season     text REFERENCES mplus_seasons,
    percentile numeric,
    at         timestamptz,
    min_score  numeric,
    players    int,
    PRIMARY KEY (season, percentile, at)
);

CREATE TABLE IF NOT EXISTS character_snapshots (
    character_id bigint REFERENCES characters,
    taken_at     timestamptz NOT NULL DEFAULT now(),
    season       text,
    score        numeric,
    item_level   numeric,
    runs         int,
    spec         text,
    raw_page_id  bigint,
    PRIMARY KEY (character_id, taken_at)
);

CREATE TABLE IF NOT EXISTS season_events (
    id      serial PRIMARY KEY,
    season  text,
    name    text NOT NULL,
    starts  date,
    ends    date,
    effect  text,
    source  text
);

CREATE OR REPLACE FUNCTION mplus_percentile(p_season text, p_score numeric, p_at timestamptz DEFAULT NULL)
RETURNS numeric LANGUAGE sql STABLE AS $$
    WITH pts AS (
        SELECT min_score AS s, fraction AS f FROM mplus_percentile_points
        WHERE season = p_season AND p_at IS NULL AND fraction > 0
        UNION ALL
        SELECT * FROM (
            SELECT DISTINCT ON (percentile) min_score, (100 - percentile) / 100.0
            FROM mplus_cutoff_history
            WHERE season = p_season AND p_at IS NOT NULL AND at <= p_at
            ORDER BY percentile, at DESC
        ) h
    ),
    lo AS (SELECT s, f FROM pts WHERE s <= p_score ORDER BY s DESC LIMIT 1),
    hi AS (SELECT s, f FROM pts WHERE s >= p_score ORDER BY s ASC LIMIT 1)
    SELECT round(100 * CASE
        WHEN coalesce(p_score, 0) <= 0 THEN NULL
        WHEN NOT EXISTS (SELECT 1 FROM hi) THEN (SELECT f FROM lo)
        WHEN NOT EXISTS (SELECT 1 FROM lo) THEN (SELECT f FROM hi)
        WHEN (SELECT s FROM hi) = (SELECT s FROM lo) THEN (SELECT f FROM lo)
        ELSE exp(ln((SELECT f FROM lo)) + (p_score - (SELECT s FROM lo)) / ((SELECT s FROM hi) - (SELECT s FROM lo))
                 * (ln((SELECT f FROM hi)) - ln((SELECT f FROM lo))))
    END, 3)
$$;

CREATE OR REPLACE FUNCTION mplus_score_at(p_season text, p_pct numeric, p_at timestamptz DEFAULT NULL)
RETURNS numeric LANGUAGE sql STABLE AS $$
    WITH pts AS (
        SELECT min_score AS s, fraction AS f FROM mplus_percentile_points
        WHERE season = p_season AND p_at IS NULL AND fraction > 0
        UNION ALL
        SELECT * FROM (
            SELECT DISTINCT ON (percentile) min_score, (100 - percentile) / 100.0
            FROM mplus_cutoff_history
            WHERE season = p_season AND p_at IS NOT NULL AND at <= p_at
            ORDER BY percentile, at DESC
        ) h
    ),
    t AS (SELECT p_pct / 100.0 AS f),
    lo AS (SELECT s, f FROM pts WHERE round(f, 5) >= round((SELECT f FROM t), 5) ORDER BY f ASC, s DESC LIMIT 1),
    hi AS (SELECT s, f FROM pts WHERE round(f, 5) <= round((SELECT f FROM t), 5) ORDER BY f DESC, s ASC LIMIT 1)
    SELECT round(CASE
        WHEN NOT EXISTS (SELECT 1 FROM lo) OR NOT EXISTS (SELECT 1 FROM hi) THEN NULL
        WHEN (SELECT f FROM hi) = (SELECT f FROM lo) THEN (SELECT s FROM lo)
        ELSE (SELECT s FROM lo) + (ln((SELECT f FROM t)) - ln((SELECT f FROM lo)))
             / (ln((SELECT f FROM hi)) - ln((SELECT f FROM lo))) * ((SELECT s FROM hi) - (SELECT s FROM lo))
    END, 2)
$$;

ALTER TABLE mplus_cutoffs ADD COLUMN IF NOT EXISTS derived boolean NOT NULL DEFAULT false;

ALTER TABLE mplus_seasons ADD COLUMN IF NOT EXISTS has_cutoffs boolean;
ALTER TABLE mplus_seasons ADD COLUMN IF NOT EXISTS cutoffs_fetched_at timestamptz;

CREATE TABLE IF NOT EXISTS unknown_realms (
    region     text NOT NULL,
    realm      text NOT NULL,
    first_seen timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (region, realm)
);

CREATE TABLE IF NOT EXISTS wow_patches (
    patch     text PRIMARY KEY,
    released  date NOT NULL,
    expansion text NOT NULL
);

CREATE TABLE IF NOT EXISTS season_rules (
    season          text PRIMARY KEY,
    rating_system   text,
    affix_split     boolean,
    ksm_requirement text,
    key_squish      text,
    notes           text,
    sources         text
);
INSERT INTO season_rules (season, rating_system, affix_split, ksm_requirement, key_squish, sources) VALUES
    ('season-7.2.0', 'raiderio_score_only', NULL, NULL, NULL, 'Raider.IO static-data (expansion 6)'),
    ('season-7.2.5', 'raiderio_score_only', NULL, NULL, NULL, 'Raider.IO static-data (expansion 6)'),
    ('season-7.3.0', 'raiderio_score_only', NULL, NULL, NULL, 'Raider.IO static-data (expansion 6)'),
    ('season-7.3.2', 'raiderio_score_only', NULL, NULL, NULL, 'Raider.IO static-data (expansion 6)'),
    ('season-bfa-1', 'raiderio_score_only', NULL, 'all dungeons at +15 in time', NULL, 'wiki: Mythic+ Rating (replaced +5/+10/+15 achievements in 9.1.0)'),
    ('season-bfa-2', 'raiderio_score_only', NULL, 'all dungeons at +15 in time', NULL, 'wiki: Mythic+ Rating'),
    ('season-bfa-3', 'raiderio_score_only', NULL, 'all dungeons at +15 in time', NULL, 'wiki: Mythic+ Rating'),
    ('season-bfa-4', 'raiderio_score_only', NULL, 'all dungeons at +15 in time', NULL, 'wiki: Mythic+ Rating'),
    ('season-sl-1',  'raiderio_score_only', NULL, 'all dungeons at +15 in time', NULL, 'wiki: Mythic+ Rating'),
    ('season-sl-2',  'blizzard_rating', true, 'rating 2000', NULL, 'wiki: Mythic+ Rating (introduced 9.1.0, 2021-06-29; Fortified/Tyrannical split until The War Within)'),
    ('season-sl-3',  'blizzard_rating', true, 'rating 2000', NULL, 'wiki: Mythic+ Rating'),
    ('season-sl-4',  'blizzard_rating', true, 'rating 2000', NULL, 'wiki: Mythic+ Rating'),
    ('season-df-1',  'blizzard_rating', true, 'rating 2000', NULL, 'wiki: Mythic+ Rating'),
    ('season-df-2',  'blizzard_rating', true, 'rating 2000', NULL, 'wiki: Mythic+ Rating'),
    ('season-df-3',  'blizzard_rating', true, 'rating 2000', NULL, 'wiki: Mythic+ Rating'),
    ('season-df-4',  'blizzard_rating', true, 'rating 2000', 'key levels squished (mapping not yet recorded)', 'wiki: Mythic+ Rating'),
    ('season-tww-1', 'blizzard_rating', false, 'rating 2000', NULL, 'wiki: Mythic+ Rating (single score from TWW)'),
    ('season-tww-2', 'blizzard_rating', false, 'rating 2000', NULL, 'wiki: Mythic+ Rating'),
    ('season-tww-3', 'blizzard_rating', false, 'rating 2000', NULL, 'wiki: Mythic+ Rating'),
    ('season-mn-1',  'blizzard_rating', false, 'rating 2000', NULL, 'wiki: Mythic+ Rating'),
    ('season-mn-2',  'blizzard_rating', false, 'rating 2000', NULL, 'wiki: Mythic+ Rating')
ON CONFLICT (season) DO NOTHING;
DO $$ BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'season_rules' AND column_name = 'key_change'
    ) AND NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'season_rules' AND column_name = 'season_changes'
    ) THEN
        ALTER TABLE season_rules RENAME COLUMN key_change TO season_changes;
    END IF;
END $$;
ALTER TABLE season_rules ADD COLUMN IF NOT EXISTS season_changes text NOT NULL DEFAULT 'none';
UPDATE season_rules r SET season_changes = v.season_changes
FROM (VALUES
    ('season-sl-3',  '10_dungeons'),
    ('season-sl-4',  '8_dungeons'),
    ('season-df-1',  'score_scaling'),
    ('season-df-4',  'key_squish'),
    ('season-tww-2', 'key_scaling;ksl_3000;resilient_keys'),
    ('season-mn-1',  'key_tuning;myth_3400'),
    ('season-mn-2',  'myth_3600')
) AS v(season, season_changes)
WHERE r.season = v.season
  AND r.season_changes IN ('none', 'squish', 'scaling', 'tuning');

CREATE TABLE IF NOT EXISTS players (
    id         bigserial PRIMARY KEY,
    key        text NOT NULL UNIQUE,
    notes      text,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS player_characters (
    player_id    bigint REFERENCES players,
    character_id bigint REFERENCES characters,
    how          text NOT NULL,
    role         text,
    PRIMARY KEY (player_id, character_id)
);
CREATE INDEX IF NOT EXISTS player_characters_character ON player_characters (character_id);

CREATE TABLE IF NOT EXISTS gold_labels (
    id         bigserial PRIMARY KEY,
    player_id  bigint REFERENCES players,
    season     text,
    trait      text NOT NULL,
    value      text NOT NULL,
    confidence text NOT NULL DEFAULT 'confirmed',
    note       text,
    labeled_by text NOT NULL,
    labeled_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS forum_accounts (
    username        text PRIMARY KEY,
    found           boolean,
    user_id         bigint,
    display_name    text,
    bio             text,
    account_created timestamptz,
    last_posted_at  timestamptz,
    last_seen_at    timestamptz,
    post_count      int,
    time_read_s     bigint,
    profile_views   int,
    alias_count     int,
    fetched_at      timestamptz,
    raw_page_id     bigint
);
ALTER TABLE forum_accounts ADD COLUMN IF NOT EXISTS failures int NOT NULL DEFAULT 0;

ALTER TABLE characters ADD COLUMN IF NOT EXISTS classic boolean;
ALTER TABLE characters ADD COLUMN IF NOT EXISTS raiderio_failures int NOT NULL DEFAULT 0;
ALTER TABLE characters ADD COLUMN IF NOT EXISTS bnet_failures int NOT NULL DEFAULT 0;
ALTER TABLE characters ADD COLUMN IF NOT EXISTS level int;
ALTER TABLE characters ADD COLUMN IF NOT EXISTS achievement_points int;

CREATE TABLE IF NOT EXISTS bnet_characters (
    character_id           bigint PRIMARY KEY REFERENCES characters,
    found                  boolean,
    level                  int,
    last_login             timestamptz,
    item_level             int,
    achievement_points     int,
    achievements_completed int,
    guild                  text,
    active_spec            text,
    honor_level            int,
    honorable_kills        int,
    pvp                    jsonb NOT NULL DEFAULT '{}',
    mounts                 int,
    pets                   int,
    toys                   int,
    fetched_at             timestamptz,
    raw_page_id            bigint
);
CREATE TABLE IF NOT EXISTS bnet_character_history (
    character_id           bigint REFERENCES characters,
    fetched_at             timestamptz,
    level                  int,
    last_login             timestamptz,
    item_level             int,
    achievement_points     int,
    achievements_completed int,
    guild                  text,
    active_spec            text,
    honor_level            int,
    honorable_kills        int,
    pvp                    jsonb,
    mounts                 int,
    pets                   int,
    toys                   int,
    PRIMARY KEY (character_id, fetched_at)
);
ALTER TABLE bnet_characters ADD COLUMN IF NOT EXISTS mythic_season int;
ALTER TABLE bnet_characters ADD COLUMN IF NOT EXISTS mythic_rating numeric;
ALTER TABLE bnet_character_history ADD COLUMN IF NOT EXISTS mythic_season int;
ALTER TABLE bnet_character_history ADD COLUMN IF NOT EXISTS mythic_rating numeric;
CREATE INDEX IF NOT EXISTS raw_pages_bnet_character ON raw_pages
    (((regexp_match(url, '/profile/wow/character/[^/?]+/[^/?]+'))[1])) WHERE kind LIKE 'bnet%';

CREATE OR REPLACE FUNCTION mplus_tier_for_pct(p_score numeric, p_pct numeric) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE
        WHEN coalesce(p_score, 0) <= 0 THEN 'none'
        WHEN p_pct IS NULL THEN NULL
        WHEN p_pct <= 1 THEN 'hardcore'
        WHEN p_pct <= 5 THEN 'mid2'
        WHEN p_pct <= 20 THEN 'mid1'
        ELSE 'casual'
    END
$$;
CREATE OR REPLACE FUNCTION mplus_tier(p_season text, p_score numeric) RETURNS text
LANGUAGE sql STABLE AS $$
    SELECT mplus_tier_for_pct(p_score, mplus_percentile(p_season, p_score))
$$;

CREATE OR REPLACE FUNCTION mplus_milestones(p_season text, p_score numeric) RETURNS text[]
LANGUAGE sql STABLE AS $$
    SELECT CASE
        WHEN NOT EXISTS (SELECT 1 FROM mplus_percentile_points WHERE season = p_season AND point LIKE 'keystone%') THEN NULL
        ELSE coalesce((SELECT array_agg(replace(point, 'keystone', 'Keystone ') ORDER BY min_score)
                       FROM mplus_percentile_points
                       WHERE season = p_season AND point LIKE 'keystone%' AND p_score >= min_score), '{}')
    END
$$;

CREATE TABLE IF NOT EXISTS player_seasons (
    player_id             bigint,
    season                text,
    best_character_id     bigint,
    best_character        text,
    class                 text,
    score                 numeric,
    pct                   numeric,
    tier                  text,
    elite                 boolean,
    characters_with_score int,
    provisional           boolean,
    PRIMARY KEY (player_id, season)
);
ALTER TABLE player_seasons ADD COLUMN IF NOT EXISTS milestones text[];
ALTER TABLE player_seasons ADD COLUMN IF NOT EXISTS milestone text;

CREATE TABLE IF NOT EXISTS people (
    player_id           bigint PRIMARY KEY,
    key                 text,
    forum_username      text,
    account_created     timestamptz,
    forum_post_count    int,
    posts_collected     int,
    first_post          timestamptz,
    last_post           timestamptz,
    retail_post_share   numeric,
    top_category        text,
    characters          int,
    retail_characters   int,
    classic_characters  int,
    raiderio_found      int,
    shared_characters   int,
    main_character      text,
    main_class          text,
    mplus_seasons       int,
    first_mplus_season  text,
    last_mplus_season   text,
    best_pct            numeric,
    best_pct_season     text,
    peak_tier           text,
    current_score       numeric,
    current_pct         numeric,
    current_tier        text,
    pvp_best_rating     int,
    pvp_best_bracket    text,
    honor_level         int,
    achievement_points  int,
    mounts              int,
    pets                int,
    toys                int,
    last_login          timestamptz,
    refreshed_at        timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE people ADD COLUMN IF NOT EXISTS best_milestone text;
ALTER TABLE people ADD COLUMN IF NOT EXISTS best_milestone_season text;
ALTER TABLE people ADD COLUMN IF NOT EXISTS current_milestone text;

CREATE TABLE IF NOT EXISTS milestone_achievements (
    achievement_id int PRIMARY KEY,
    name           text,
    milestone      text,
    season         text
);

CREATE TABLE IF NOT EXISTS character_milestones (
    character_id   bigint,
    achievement_id int,
    milestone      text,
    season         text,
    achieved_at    timestamptz,
    PRIMARY KEY (character_id, achievement_id)
);
CREATE INDEX IF NOT EXISTS character_milestones_season ON character_milestones (season, milestone);
ALTER TABLE character_milestones ADD COLUMN IF NOT EXISTS fetched_at timestamptz;
UPDATE character_milestones m SET fetched_at = b.fetched_at FROM bnet_characters b
WHERE m.fetched_at IS NULL AND b.character_id = m.character_id;
ALTER TABLE character_milestones ALTER COLUMN fetched_at SET DEFAULT now();

CREATE TABLE IF NOT EXISTS character_best_runs (
    character_id    bigint,
    keystone_run_id bigint,
    season          text,
    dungeon         text,
    mythic_level    int,
    score           numeric,
    completed_at    timestamptz,
    clear_time_ms   bigint,
    par_time_ms     bigint,
    upgrades        int,
    spec            text,
    role            text,
    first_seen      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (character_id, keystone_run_id)
);
CREATE INDEX IF NOT EXISTS character_best_runs_season ON character_best_runs (season, completed_at);

CREATE TABLE IF NOT EXISTS character_weekly_runs (
    character_id    bigint,
    keystone_run_id bigint,
    season          text,
    dungeon         text,
    mythic_level    int,
    score           numeric,
    completed_at    timestamptz,
    clear_time_ms   bigint,
    par_time_ms     bigint,
    upgrades        int,
    spec            text,
    role            text,
    first_seen      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (character_id, keystone_run_id)
);
CREATE INDEX IF NOT EXISTS character_weekly_runs_season ON character_weekly_runs (season, completed_at);
ALTER TABLE character_snapshots ADD COLUMN IF NOT EXISTS prev_week_runs int;
ALTER TABLE character_best_runs ADD COLUMN IF NOT EXISTS timed boolean
    GENERATED ALWAYS AS (clear_time_ms <= par_time_ms) STORED;
ALTER TABLE character_weekly_runs ADD COLUMN IF NOT EXISTS timed boolean
    GENERATED ALWAYS AS (clear_time_ms <= par_time_ms) STORED;

ALTER TABLE player_seasons ADD COLUMN IF NOT EXISTS milestone_dates jsonb;
ALTER TABLE player_seasons ADD COLUMN IF NOT EXISTS last_best_run_at timestamptz;

INSERT INTO sources (name) VALUES ('blizzard_forums'), ('youtube'), ('raiderio'), ('blizzard_api') ON CONFLICT DO NOTHING;
