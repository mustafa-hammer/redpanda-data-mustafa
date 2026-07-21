"""Postgres access for the worker.

One UPSERT that writes the model columns and flips status -> 'briefed'. It includes the event
columns on INSERT so it's race-safe: if the worker beats Connect's sink, the row still lands fully;
if Connect already wrote the 'pending' row, ON CONFLICT touches only the model columns — so the two
writers own disjoint columns and never clobber each other.

Note two topic fields map to differently-named columns: time -> event_time, updated ->
event_updated. `review_status` is the USGS review state (automatic|reviewed) — distinct from the
workflow `status` column (pending|briefed|...), which this worker sets to 'briefed'.
"""

import math
from typing import Any

import psycopg
from psycopg.rows import dict_row

from models import RiskBrief

_UPSERT = """
INSERT INTO briefs (
    id, mag, place, event_time, event_updated, lon, lat, depth, detail, title, review_status,
    brief, is_sequence, confidence, label, status
) VALUES (
    %(id)s, %(mag)s, %(place)s, %(event_time)s, %(event_updated)s, %(lon)s, %(lat)s, %(depth)s,
    %(detail)s, %(title)s, %(review_status)s,
    %(brief)s, %(is_sequence)s, %(confidence)s, %(label)s, %(status)s
)
ON CONFLICT (id) DO UPDATE SET
    brief       = EXCLUDED.brief,
    is_sequence = EXCLUDED.is_sequence,
    confidence  = EXCLUDED.confidence,
    label       = EXCLUDED.label,
    status      = EXCLUDED.status,
    updated_at  = now()
"""


def connect(dsn: str) -> psycopg.Connection:
    """Open an autocommit connection to the store."""
    # autocommit: each UPSERT is its own transaction, committed before we commit the Kafka offset.
    return psycopg.connect(dsn, autocommit=True)


def _event_params(event: dict[str, Any]) -> dict[str, Any]:
    # The event-owned columns, shared by every write path (brief, skip). Two topic fields are
    # renamed to dodge reserved-word/audit clashes: time -> event_time, updated -> event_updated.
    return {
        "id": event["id"],
        "mag": event.get("mag"),
        "place": event.get("place"),
        "event_time": event.get("time"),
        "event_updated": event.get("updated"),
        "lon": event.get("lon"),
        "lat": event.get("lat"),
        "depth": event.get("depth"),
        "detail": event.get("detail"),
        "title": event.get("title"),
        "review_status": event.get("review_status"),
    }


def upsert_brief(
    conn: psycopg.Connection, event: dict[str, Any], brief: RiskBrief, status: str = "briefed"
) -> None:
    """Write the model columns and outcome status for an event (INSERT, or ON CONFLICT update)."""
    # status is the reasoning outcome: 'briefed' | 'needs_review' | 'unclassified'. It rides in the
    # same row as the model columns so ON CONFLICT keeps the verdict and its status consistent.
    params = _event_params(event) | {
        "brief": brief.brief,
        "is_sequence": brief.is_sequence,
        "confidence": brief.confidence,
        "label": brief.label,
        "status": status,
    }
    with conn.cursor() as cur:
        cur.execute(_UPSERT, params)


# Routing decided this event isn't worth an LLM call. The WHERE guard flips ONLY a 'pending' row:
# a later re-poll that no longer clears the routing bar must not downgrade a brief we already wrote.
_SKIP = """
INSERT INTO briefs (
    id, mag, place, event_time, event_updated, lon, lat, depth, detail, title, review_status,
    status
) VALUES (
    %(id)s, %(mag)s, %(place)s, %(event_time)s, %(event_updated)s, %(lon)s, %(lat)s, %(depth)s,
    %(detail)s, %(title)s, %(review_status)s, 'skipped'
)
ON CONFLICT (id) DO UPDATE SET
    status     = 'skipped',
    updated_at = now()
WHERE briefs.status = 'pending'
"""


def mark_skipped(conn: psycopg.Connection, event: dict[str, Any]) -> None:
    """Record that routing skipped this event, without touching a brief already written."""
    with conn.cursor() as cur:
        cur.execute(_SKIP, _event_params(event))


def _bbox(lat: float, lon: float, radius_km: float) -> dict[str, float]:
    """An equirectangular bounding box around (lat, lon): a cluster heuristic, not seismology.

    1° lat ≈ 111 km; longitude is scaled by cos(lat). Cheap and index-friendly; cos is floored so
    the box stays finite near the poles. Returns the four bounds as query params.
    """
    dlat = radius_km / 111.0
    dlon = radius_km / (111.0 * max(math.cos(math.radians(lat)), 0.01))
    return {
        "lat_lo": lat - dlat,
        "lat_hi": lat + dlat,
        "lon_lo": lon - dlon,
        "lon_hi": lon + dlon,
    }


# Shared WHERE clause for the nearby-events window, so count_nearby (routing) and nearby_stats
# (the prompt) always scope the same box + time window.
_NEARBY_WHERE = """
    WHERE id <> %(id)s
      AND event_time >= now() - make_interval(days => %(days)s)
      AND lat BETWEEN %(lat_lo)s AND %(lat_hi)s
      AND lon BETWEEN %(lon_lo)s AND %(lon_hi)s
"""


def count_nearby(
    conn: psycopg.Connection,
    lat: float,
    lon: float,
    radius_km: float,
    days: int,
    exclude_id: str,
) -> int:
    """Count prior events near (lat, lon) within the last `days`, excluding this event (routing)."""
    params = {"id": exclude_id, "days": days, **_bbox(lat, lon, radius_km)}
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM briefs" + _NEARBY_WHERE, params)
        return cur.fetchone()[0]


def nearby_stats(
    conn: psycopg.Connection,
    lat: float,
    lon: float,
    radius_km: float,
    days: int,
    exclude_id: str,
) -> dict[str, float | int | None]:
    """Summarize prior nearby events for the prompt: how many, how big, how shallow.

    Depth matters because induced seismicity skews shallow; a dense shallow cluster is a stronger
    inducement signal than an isolated event. Aggregates are None when no neighbors exist.
    """
    params = {"id": exclude_id, "days": days, **_bbox(lat, lon, radius_km)}
    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*), max(mag), min(depth), avg(depth) FROM briefs" + _NEARBY_WHERE,
            params,
        )
        count, max_mag, min_depth, avg_depth = cur.fetchone()
    return {
        "count": count,
        "max_mag": float(max_mag) if max_mag is not None else None,
        "min_depth_km": float(min_depth) if min_depth is not None else None,
        "avg_depth_km": round(float(avg_depth), 1) if avg_depth is not None else None,
    }


# --- Read side (used by the serve layer; the worker never reads these) -----------------------

# The columns the API exposes. event_time is aliased to `time` to match the topic/serve shape. This
# is a fixed constant (never user input), so interpolating it into the query is safe.
_SERVE_COLS = "id, place, mag, event_time AS time, label, is_sequence, confidence, status, brief"


def list_briefs(
    conn: psycopg.Connection, limit: int, status: str | None = None
) -> list[dict[str, Any]]:
    """Recent briefs, newest first, optionally filtered by workflow status. dict rows for JSON/HTML."""
    where = "WHERE status = %(status)s" if status is not None else ""
    params = {"limit": limit, "status": status}
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            f"SELECT {_SERVE_COLS} FROM briefs {where} "
            "ORDER BY event_time DESC NULLS LAST LIMIT %(limit)s",
            params,
        )
        return cur.fetchall()


def get_brief(conn: psycopg.Connection, brief_id: str) -> dict[str, Any] | None:
    """One brief by USGS event id, or None if there's no such row."""
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(f"SELECT {_SERVE_COLS} FROM briefs WHERE id = %(id)s", {"id": brief_id})
        return cur.fetchone()
