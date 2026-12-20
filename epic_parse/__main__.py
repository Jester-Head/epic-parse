"""Command line entry point for `python -m epic_parse <command>` (see --help)."""
import argparse
import importlib
import importlib.util
import logging
import os
import pkgutil
import sys
from datetime import date
from pathlib import Path
from typing import LiteralString

from psycopg import sql as pgsql

from epic_parse import db, milestones, people, wow_patches
from epic_parse.sources import blizzard_api, blizzard_forums, forum_profiles, raiderio

SOURCES = {"blizzard": blizzard_forums, "bnet": blizzard_api, "profiles": forum_profiles, "raiderio": raiderio}


def load_local() -> list:
    """Load optional private modules as `epic_parse.local` ($EPIC_PARSE_LOCAL, private/local/ or epic_parse/local/).

    CLI_NAME registers a fetch/parse source. add_commands/run_command add subcommands."""
    root = Path(os.environ.get("EPIC_PARSE_LOCAL") or Path(__file__).resolve().parent.parent / "private" / "local")
    spec = importlib.util.spec_from_file_location("epic_parse.local", root / "__init__.py",
                                                  submodule_search_locations=[str(root)])
    if (root / "__init__.py").is_file() and spec and spec.loader:
        local = importlib.util.module_from_spec(spec)
        sys.modules["epic_parse.local"] = local
        spec.loader.exec_module(local)
    else:
        try:
            local = importlib.import_module("epic_parse.local")
        except ImportError:
            return []
    modules = [importlib.import_module(f"epic_parse.local.{m.name}") for m in pkgutil.iter_modules(local.__path__)]
    SOURCES.update({m.CLI_NAME: m for m in modules if hasattr(m, "CLI_NAME")})
    return modules


def main() -> None:
    local_modules = load_local()
    parser = argparse.ArgumentParser(prog="epic_parse", description="Collect WoW community data into Postgres.")
    parser.add_argument("-v", "--verbose", action="store_true", help="show debug logging")
    parser.add_argument("--log", metavar="FILE",
                        help="append all output (logging, prints, errors) to FILE; for windowless runs with pythonw")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init-db", help="create the database (if needed) and apply db/schema.sql")

    p_fetch = sub.add_parser("fetch", help="download data from a source into raw_pages")
    p_fetch.add_argument("source", choices=SOURCES)
    p_fetch.add_argument("--category", action="append", dest="categories", metavar="SLUG",
                         help="category to crawl, e.g. gameplay (repeatable; default: the main ones)")
    p_fetch.add_argument("--max-pages", type=int, help="list pages per category (30 topics each)")
    p_fetch.add_argument("--max-topics", type=int, help="stop after this many new/changed topics")
    p_fetch.add_argument("--since", metavar="YYYY-MM-DD", type=date.fromisoformat,
                         help="blizzard: only topics active since this date; each category stops once it reaches older ones")
    p_fetch.add_argument("--limit", type=int, help="raiderio / profiles: max lookups this run")
    p_fetch.add_argument("--workers", type=int, help="raiderio / bnet: lookups to run in parallel (default 1 raiderio, 4 bnet)")
    p_fetch.add_argument("--retry-failed", action="store_true", default=None,
                         help="raiderio / bnet: also retry characters whose lookup failed after all retries before")
    p_fetch.add_argument("--alts", action="store_true", default=None,
                         help="raiderio: look up posters' other characters (from forum profiles) instead of the posters")
    p_fetch.add_argument("--refresh-days", type=int,
                         help="raiderio / bnet / profiles: re-fetch characters last fetched more than N days ago (default 30)")
    p_fetch.add_argument("--delay", type=float, help="seconds between requests (default: 1.5 forums and profiles, 1.2 raiderio)")

    p_parse = sub.add_parser("parse", help="turn unparsed raw pages into threads/posts rows")
    p_parse.add_argument("source", choices=SOURCES)

    p_tag = sub.add_parser("tag-patches", help="tag forum posts with game version, expansion and patch")
    p_tag.add_argument("--overwrite", action="store_true",
                       help="re-tag every post, not just untagged ones (e.g. after editing wow_patches.py)")
    p_tag.add_argument("--source", choices=["blizzard_forums", "reddit"], default="blizzard_forums",
                       help="which source to tag (default: blizzard_forums)")

    p_snap = sub.add_parser("snapshot", help="weekly Raider.IO snapshot (score, item level) of tracked characters")
    p_snap.add_argument("--limit", type=int, help="max characters this run")

    sub.add_parser("milestones", help="map keystone achievements and backfill milestone dates and best runs")

    sub.add_parser("people", help="rebuild people / player_seasons (one row per person) and summarize")

    for m in local_modules:
        if hasattr(m, "add_commands"):
            m.add_commands(sub)

    sub.add_parser("stats", help="show row counts")

    args = parser.parse_args()
    if args.log:
        sys.stdout = sys.stderr = open(args.log, "a", encoding="utf-8", buffering=1)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, stream=sys.stderr,
                        format="%(asctime)s %(levelname)-7s %(message)s",
                        datefmt="%Y-%m-%d %H:%M:%S" if args.log else "%H:%M:%S")
    logging.getLogger("httpx").setLevel(logging.WARNING)

    if args.command == "init-db":
        db.init_db()
        return

    with db.connect() as conn:
        if args.command == "fetch":
            options = {k: v for k, v in vars(args).items()
                       if k in ("categories", "max_pages", "max_topics", "limit", "delay", "workers", "retry_failed",
                                "refresh_days", "alts") and v is not None}
            if args.since:
                options["since"] = args.since.isoformat()
            SOURCES[args.source].fetch(conn, **options)
        elif args.command == "parse":
            SOURCES[args.source].parse(conn)
        elif args.command == "snapshot":
            raiderio.snapshot(conn, limit=args.limit)
        elif args.command == "tag-patches":
            wow_patches.tag_posts(conn, source=args.source, overwrite=args.overwrite)
        elif args.command == "milestones":
            milestones.backfill(conn, blizzard_api.Token())
        elif args.command == "people":
            people.refresh(conn)
            summaries: list[tuple[str, LiteralString]] = [
                ("people", "SELECT count(*), count(*) FILTER (WHERE characters > 0), count(*) FILTER (WHERE raiderio_found > 0) FROM people"),
                ("peak Mythic+ tier", "SELECT coalesce(peak_tier, 'unknown'), count(*) FROM people GROUP BY 1 ORDER BY 2 DESC"),
                ("current season tier (provisional)", "SELECT coalesce(current_tier, '(no score)'), count(*) FROM people GROUP BY 1 ORDER BY 2 DESC"),
            ]
            for label, query in summaries:
                print(f"{label}: {conn.execute(query).fetchall()}")
        elif any(hasattr(m, "run_command") and m.run_command(conn, args) for m in local_modules):
            pass
        elif args.command == "stats":
            for table in ("raw_pages", "threads", "posts"):
                count = db.scalar(conn, pgsql.SQL("SELECT count(*) FROM {}").format(pgsql.Identifier(table)))
                print(f"{table:<10} {count:>10,}")
            for name, threads, posts in conn.execute(
                "SELECT s.name, (SELECT count(*) FROM threads t WHERE t.source_id = s.id), "
                "(SELECT count(*) FROM posts p WHERE p.source_id = s.id) FROM sources s ORDER BY s.name"
            ):
                print(f"  {name:<16} {threads:>9,} threads {posts:>11,} posts")
            unparsed = db.scalar(conn, "SELECT count(*) FROM raw_pages WHERE parsed_at IS NULL "
                                       "AND kind IN ('topic', 'posts') AND status = 200")
            print(f"unparsed   {unparsed:>10,}")


if __name__ == "__main__":
    main()
