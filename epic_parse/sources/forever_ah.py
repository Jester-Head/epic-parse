"""Fill missing Forever auction snapshots in auction_prices from forever-ah.com's hourly history."""
import logging
from datetime import UTC, datetime, timedelta

import httpx

from epic_parse.db import source_id
from epic_parse.fetch import Fetcher, _saved_url

log = logging.getLogger(__name__)

SOURCE = "forever_ah"
API = "https://forever-ah.com/v1"
NAMESPACE = "dynamic-forever-us"
HISTORY_DAYS = 62
MAX_SPACING = timedelta(minutes=90)


def _snapshots(conn, house: int, since: datetime) -> list[datetime]:
    # One index probe per snapshot instead of reading every row since `since`.
    return [t for (t,) in conn.execute(
        """WITH RECURSIVE s(t) AS (
               SELECT min(snapshot_at) FROM auction_prices
               WHERE namespace = %(ns)s AND connected_realm = 0 AND house = %(house)s AND snapshot_at >= %(since)s
               UNION ALL
               SELECT (SELECT min(snapshot_at) FROM auction_prices
                       WHERE namespace = %(ns)s AND connected_realm = 0 AND house = %(house)s AND snapshot_at > s.t)
               FROM s WHERE s.t IS NOT NULL)
           SELECT t FROM s WHERE t IS NOT NULL""",
        {"ns": NAMESPACE, "house": house, "since": since})]


def _items(conn, house: int, before: datetime, after: datetime) -> list[int]:
    """Item ids listed on either side of a gap, most auctions first."""
    return [i for (i,) in conn.execute(
        """SELECT item_id FROM auction_prices
           WHERE namespace = %s AND connected_realm = 0 AND house = %s AND snapshot_at IN (%s, %s)
           GROUP BY item_id ORDER BY sum(auctions) DESC""", (NAMESPACE, house, before, after))]


def _history_url(house_key: int, item_id: int, before: datetime, after: datetime) -> str:
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    # Encoded the way Fetcher saves it, so stored responses are found by url.
    return _saved_url(httpx.URL(f"{API}/houses/{house_key}/items/{item_id}/history"
                                f"?from={before.astimezone(UTC):{fmt}}&to={after.astimezone(UTC):{fmt}}"))


def _points(data: dict) -> dict:
    return {"points": data.get("points") or []}


def _fill_gap(conn, fetcher: Fetcher, house: int, house_key: int, before: datetime, after: datetime) -> None:
    items = _items(conn, house, before, after)
    urls = {item: _history_url(house_key, item, before, after) for item in items}
    cached = dict(conn.execute(
        """SELECT DISTINCT ON (url) url, body->'points' FROM raw_pages
           WHERE source_id = %s AND url = ANY(%s) AND status = 200 ORDER BY url, fetched_at DESC""",
        (fetcher.source_id, list(urls.values()))).fetchall())
    log.info("  house %s: gap from %s to %s, %s items (%s already fetched)", house, before, after,
             f"{len(items):,}", f"{len(cached):,}")
    rows, failed, probed = [], 0, False
    for n, item in enumerate(items, 1):
        points = cached.get(urls[item])
        if points is None:
            try:
                _, data = fetcher.get_json(urls[item], "forever_ah_history", transform=_points)
            except RuntimeError as e:
                log.warning("  house %s item %s: %s", house, item, e)
                failed += 1
                continue
            if data is None:
                continue
            points = data["points"]
        inside = [p for p in points if before < datetime.fromisoformat(p["ts"]) < after]
        if not probed:
            if not inside:
                log.info("  house %s: forever-ah.com has no snapshot in this gap either", house)
                return
            probed = True
        rows.extend((NAMESPACE, 0, house, datetime.fromisoformat(p["ts"]), item, 0, None, p["listings"],
                     p["quantity"], p["min_unit"], p["median_unit"]) for p in inside)
        if n % 1000 == 0:
            log.info("  house %s: %s of %s items", house, f"{n:,}", f"{len(items):,}")
    if failed:
        log.warning("  house %s: %s items failed, so the gap is left for a rerun", house, f"{failed:,}")
        return
    with conn.transaction(), conn.cursor() as cur, cur.copy(
        """COPY auction_prices (namespace, connected_realm, house, snapshot_at, item_id, pet_species,
                                bonus_lists, auctions, quantity, min_price, median_price) FROM STDIN""") as copy:
        for row in rows:
            copy.write_row(row)
    log.info("  house %s: stored %s rows in %s snapshots", house, f"{len(rows):,}", len({r[3] for r in rows}))


def backfill(conn, since: datetime | None = None, dry_run: bool = False, delay: float = 1.0) -> None:
    """Fill gaps between stored Forever snapshots with forever-ah.com's hourly history.

    Its history merges every item variant, so rows are stored with bonus_lists NULL. A gap is stored
    only once all its items are fetched. Responses stay in raw_pages, so a rerun doesn't fetch them again.
    """
    oldest = datetime.now(UTC) - timedelta(days=HISTORY_DAYS)
    since = max(since, oldest) if since else oldest
    fetcher = Fetcher(conn, source_id(conn, SOURCE), delay=delay)
    try:
        _, data = fetcher.get_json(f"{API}/houses", "forever_ah_houses", transform=lambda d: {"houses": d})
        keys = {h["house_id"]: h["house_key"] for h in (data or {}).get("houses", [])
                if h["region"] == "us" and h["house_type"] == "real"}
        if not keys:
            log.warning("forever-ah.com listed no US auction houses")
        log.info("Forever snapshot gaps since %s", f"{since:%Y-%m-%d %H:%M}")
        for house, key in sorted(keys.items()):
            snapshots = _snapshots(conn, house, since)
            for before, after in zip(snapshots, snapshots[1:]):
                if after - before <= MAX_SPACING:
                    continue
                if dry_run:
                    log.info("  house %s: gap from %s to %s, %s items", house, before, after,
                             f"{len(_items(conn, house, before, after)):,}")
                else:
                    _fill_gap(conn, fetcher, house, key, before, after)
    finally:
        fetcher.close()
