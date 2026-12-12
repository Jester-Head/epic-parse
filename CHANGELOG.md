# Changelog

All notable changes to Epic Parse. Format based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versions follow [Semantic Versioning](https://semver.org/).

## [0.5.0] - 2026-12-11

First release in this repository.

### Added
- Collection and parsing of the Blizzard WoW forums, forum profiles, Raider.IO and the Blizzard
  profile API, with every response kept in `raw_pages` so parsers can be re-run.
- Patch tagging (`tag-patches`), with the retail patch list in a `wow_patches` table.
- Weekly Mythic+ score snapshots, season percentile curves, tiers, keystone milestones and best runs.
- One row per person (`people`) and per person per season (`player_seasons`).
- Tests, type checking, pre-commit leak checks and CI.
