"""Read-only serve layer over the briefs store.

FastAPI reading Postgres and nothing else — it never calls the model (that's the worker's job) and
never produces to the topic. Keeping the seam clean means the serve process needs no ANTHROPIC_API_KEY
and no Kafka: a compromise or a bug here can't touch the reasoning path or spend on the API.

Run: uvicorn serve:app --host 0.0.0.0 --port 8000
"""

import html
import os
from typing import Any

import psycopg
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse

import db

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://quakes:quakes@postgres:5432/quakes")
# Display only. The same env var the worker reads for reasoning, surfaced so the page can show which
# model is configured. Serve still has no API key, so this is a label, not a capability. Note it's
# the *current* setting, not a per-row stamp — rows don't record which model produced them (a gotcha).
MODEL = os.environ.get("ANTHROPIC_MODEL", "claude-opus-4-8")

app = FastAPI(title="USGS quake briefs", description="Read-only view of reasoned earthquake briefs.")


def _conn() -> psycopg.Connection:
    # A short-lived connection per request. Reads are light (a human hitting an endpoint), so a
    # connection pool would be overbuilding; the context manager commits/closes on exit.
    return db.connect(DATABASE_URL)


@app.get("/briefs")
def read_briefs(
    limit: int = Query(50, ge=1, le=500),
    status: str | None = Query(None, description="filter: briefed | needs_review | unclassified | skipped | pending"),
) -> list[dict[str, Any]]:
    """Recent briefs as JSON, newest first."""
    with _conn() as conn:
        return db.list_briefs(conn, limit, status)


@app.get("/briefs/{brief_id}")
def read_brief(brief_id: str) -> dict[str, Any]:
    """One brief by USGS event id; 404 if there's no such row."""
    with _conn() as conn:
        row = db.get_brief(conn, brief_id)
    if row is None:
        raise HTTPException(status_code=404, detail="brief not found")
    return row


@app.get("/", response_class=HTMLResponse)
def index() -> str:
    """A bare, server-rendered list — no JS — to eyeball freshness and the briefs at a glance."""
    with _conn() as conn:
        rows = db.list_briefs(conn, 50, None)
    return _PAGE.format(count=len(rows), model=MODEL, rows="\n".join(_row_html(r) for r in rows))


def _row_html(r: dict[str, Any]) -> str:
    conf = "" if r["confidence"] is None else f"{r['confidence']:.2f}"
    mag = "" if r["mag"] is None else f"{r['mag']:.1f}"
    return (
        "<tr>"
        f"<td class=t>{html.escape(str(r['time']) if r['time'] else '')}</td>"
        f"<td>{html.escape(r['place'] or '')}</td>"
        f"<td class=n>{mag}</td>"
        f"<td>{html.escape(r['label'] or '')}</td>"
        f"<td class=c>{'true' if r['is_sequence'] else 'false'}</td>"
        f"<td class=n>{conf}</td>"
        f"<td>{html.escape(r['status'] or '')}</td>"
        f"<td>{html.escape(r['brief'] or '')}</td>"
        "</tr>"
    )


_PAGE = """<!doctype html>
<html><head><meta charset="utf-8"><title>USGS quake briefs</title>
<style>
 body {{ font: 14px system-ui, sans-serif; margin: 2rem; color: #222; max-width: 1100px; }}
 h1 {{ font-size: 1.2rem; margin-bottom: .2rem; }} .meta {{ color: #666; font-weight: normal; }}
 .intro {{ color: #333; line-height: 1.5; }}
 code {{ background: #f4f4f4; padding: 0 4px; border-radius: 3px; }}
 dl.legend {{ display: grid; grid-template-columns: max-content 1fr; gap: 2px 12px; margin: 1rem 0;
   padding: .75rem 1rem; background: #fafafa; border: 1px solid #eee; border-radius: 6px; font-size: 13px; }}
 dl.legend dt {{ font-weight: 600; }} dl.legend dd {{ margin: 0; color: #444; }}
 ul.labels {{ margin: .3rem 0 0; padding-left: 1.1rem; }} ul.labels li {{ margin: 1px 0; }}
 table {{ border-collapse: collapse; width: 100%; margin-top: 1rem; }}
 th, td {{ text-align: left; padding: 6px 10px; border-bottom: 1px solid #eee; vertical-align: top; }}
 th {{ border-bottom: 2px solid #ccc; }} .n {{ text-align: right; }} .t {{ white-space: nowrap; }}
 .c {{ text-align: center; }}
</style></head>
<body>
<h1>USGS quake briefs <span class="meta">— {count} most recent</span></h1>
<p class="intro">
 Each row is a recent earthquake from the USGS hourly feed. A reasoning model reads the location,
 depth, and nearby recent activity and attributes the quake as <b>natural</b> or <b>human-induced</b>
 (wastewater injection, geothermal, or mining), then writes a short risk brief — the judgment a plain
 magnitude number can't make. Reasoning model: <code>{model}</code>
 <span class="meta">(the worker's current setting; rows aren't individually stamped with the model
 that produced them — see the README gotchas).</span>
</p>
<dl class="legend">
 <dt>time (UTC)</dt><dd>when the quake occurred (USGS event time).</dd>
 <dt>place</dt><dd>USGS location description.</dd>
 <dt>mag</dt><dd>magnitude.</dd>
 <dt>label</dt><dd>the attribution — one of:
   <ul class="labels">
    <li><code>natural</code> &mdash; tectonic; no human cause.</li>
    <li><code>induced-injection</code> &mdash; triggered by wastewater or fluid injection (oil &amp; gas).</li>
    <li><code>induced-geothermal</code> &mdash; triggered by geothermal energy operations (e.g. The Geysers).</li>
    <li><code>induced-mining</code> &mdash; triggered by mining or extraction.</li>
    <li><code>volcanic</code> &mdash; volcanic or magmatic origin.</li>
    <li><code>uncertain</code> &mdash; signals conflict or are too thin to attribute.</li>
   </ul>
  </dd>
 <dt>sequence</dt><dd>true if the model judged this part of an ongoing sequence / swarm (a clustering signal).</dd>
 <dt>conf</dt><dd>the model's self-reported confidence, 0&ndash;1; below 0.5 the brief is routed to needs_review instead of briefed.</dd>
 <dt>status</dt><dd>outcome &mdash; briefed (attributed) &middot; needs_review (low confidence) &middot; unclassified (model output unusable) &middot; skipped (too minor to reason on) &middot; pending (not yet reasoned).</dd>
 <dt>brief</dt><dd>the model's short regional risk brief.</dd>
</dl>
<table>
<tr><th>time (UTC)</th><th>place</th><th class=n>mag</th><th>label</th><th class=c>sequence</th>
<th class=n>conf</th><th>status</th><th>brief</th></tr>
{rows}
</table>
</body></html>"""
