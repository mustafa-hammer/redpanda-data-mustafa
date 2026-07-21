"""The reasoner: route → assemble → (model → parse → fallback → confidence branch, landing next).

route() is the cheap pre-check — cost control on top of the Connect filter. build_prompt() assembles
what the model reasons over: the event, Connect's per-event detail fields, and nearby-cluster stats.
The Anthropic call that consumes SYSTEM + build_prompt() is the next sub-step.
"""

import json
import logging
import os
import time
from typing import Any

import anthropic
import psycopg
from pydantic import ValidationError

import db
from models import RiskBrief

log = logging.getLogger("reason")

# Routing knobs (env-overridable). An event earns an LLM call if it clears the reasoning magnitude
# bar OR sits in an active nearby cluster — small quakes are only interesting as part of a swarm,
# which is exactly the signal induced seismicity tends to show.
REASON_MAG_THRESHOLD = float(os.environ.get("REASON_MAG_THRESHOLD", "2.5"))
CLUSTER_RADIUS_KM = float(os.environ.get("CLUSTER_RADIUS_KM", "100"))
CLUSTER_DAYS = int(os.environ.get("CLUSTER_DAYS", "30"))
CLUSTER_MIN = int(os.environ.get("CLUSTER_MIN", "3"))

# Model call knobs.
MODEL = os.environ.get("ANTHROPIC_MODEL", "claude-opus-4-8")
MAX_TOKENS = int(os.environ.get("REASON_MAX_TOKENS", "2048"))
MAX_ATTEMPTS = int(os.environ.get("REASON_MAX_ATTEMPTS", "3"))  # transient API-error retries

# Parse/reasoning knobs.
PARSE_ATTEMPTS = int(os.environ.get("REASON_PARSE_ATTEMPTS", "2"))  # model call + repair retries
CONFIDENCE_THRESHOLD = float(os.environ.get("REASON_CONFIDENCE_THRESHOLD", "0.5"))

# Appended to the prompt when the model's reply didn't parse, to steer the retry.
REPAIR = (
    "Your previous reply did not parse as the required JSON. Respond with ONLY a single JSON object, "
    'no prose and no code fences: {"label": <one allowed label>, "is_sequence": <true|false>, '
    '"confidence": <0.0-1.0>, "brief": <string>}.'
)

# Stable instructions (kept separate from the per-event facts so the volatile part stays small).
# Grounding is pure LLM world-knowledge — no in-repo region table — so we explicitly ask the model
# to NAME the region and its reason, and to lower confidence when it doesn't recognize the location.
# That makes the judgment auditable and routes shaky calls to human review via the confidence branch.
SYSTEM = """You attribute earthquakes as natural or human-induced and write a short regional risk brief.

For the single event in the user message, decide whether it is a naturally occurring earthquake or
one induced by human activity, then justify it.

Weigh these signals:
- Location: identify the region/basin the coordinates fall in and whether it is a known area of
  induced seismicity (e.g. wastewater injection in the Permian Basin or Oklahoma, geothermal
  operations at The Geysers, mining districts). Name the region and say why it does or doesn't point
  to inducement. If you do not recognize the location as a known induced area, treat it as natural
  unless the other signals strongly indicate otherwise.
- Depth: induced events are typically shallow (roughly < 5-10 km); deep events are almost always
  natural (tectonic).
- Clustering: `nearby_recent` summarizes prior events within ~100 km over the last 30 days. A dense,
  shallow swarm is consistent with induced seismicity or an ongoing sequence.
- Focal mechanism and magnitude type, when present, for faulting style and event character.

Choose exactly one label:
- "natural" - tectonic, no human cause
- "induced-injection" - wastewater or fluid injection (oil & gas)
- "induced-geothermal" - geothermal energy operations
- "induced-mining" - mining / extraction
- "volcanic" - volcanic or magmatic origin
- "uncertain" - signals conflict or are too thin to attribute

Calibrate `confidence` (0.0-1.0) honestly: high only when location and physics agree; low when the
location is unfamiliar, the detail is thin, or signals conflict — a low score routes the event to
human review rather than being trusted.

Respond with ONLY a JSON object, no prose and no code fences, exactly:
{"label": "<one label above>", "is_sequence": <true|false>, "confidence": <0.0-1.0>, "brief": "<1-3 sentence brief naming the region and the deciding signals>"}"""


def route(event: dict[str, Any], conn: psycopg.Connection) -> bool:
    """True if this event warrants an LLM call, False to skip it.

    Two independent reasons to reason: a large-enough magnitude, or membership in an active nearby
    cluster. The cluster query only runs when the cheap magnitude check fails, so most events cost
    one comparison and no DB round-trip.
    """
    mag = event.get("mag")
    if mag is not None and mag >= REASON_MAG_THRESHOLD:
        return True
    lat, lon = event.get("lat"), event.get("lon")
    if lat is None or lon is None:
        return False
    nearby = db.count_nearby(conn, lat, lon, CLUSTER_RADIUS_KM, CLUSTER_DAYS, event["id"])
    return nearby >= CLUSTER_MIN


def reasoning_available() -> bool:
    """True if an Anthropic API key is configured. The worker skips reasoning when it isn't."""
    return bool(os.environ.get("ANTHROPIC_API_KEY"))


_client: anthropic.Anthropic | None = None


def _get_client() -> anthropic.Anthropic:
    # Lazy so importing this module (e.g. the offline fallback test) needs no API key — only an
    # actual call does. The client reads ANTHROPIC_API_KEY from the environment. max_retries=0
    # hands the retry policy to our own loop below, so it's explicit rather than hidden in the SDK.
    global _client
    if _client is None:
        _client = anthropic.Anthropic(max_retries=0)
    return _client


def call_model(user: str) -> str:
    """One reasoning call, retried on transient API errors. Returns the raw text response.

    Only transient failures (network, timeout, rate limit, 5xx/overload) are retried, with simple
    exponential backoff. A 400/auth error means our request is wrong, so it surfaces immediately
    instead of being retried pointlessly. Parsing/repair of the (possibly dirty) text is a separate
    concern, handled at the RiskBrief boundary in the next sub-step.
    """
    client = _get_client()
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            resp = client.messages.create(
                model=MODEL,
                max_tokens=MAX_TOKENS,
                system=SYSTEM,
                thinking={"type": "adaptive"},  # let the model reason before committing to a label
                messages=[{"role": "user", "content": user}],
            )
            # Adaptive thinking yields thinking blocks before the answer; keep only the text.
            return "".join(b.text for b in resp.content if b.type == "text")
        except anthropic.AuthenticationError:
            # Not retryable — the key is missing or invalid. Say so clearly instead of a raw 401.
            log.error("Anthropic authentication failed — check ANTHROPIC_API_KEY")
            raise
        except (
            anthropic.APIConnectionError,  # includes APITimeoutError
            anthropic.RateLimitError,
            anthropic.InternalServerError,  # 5xx incl. 529 overloaded
        ) as exc:
            if attempt == MAX_ATTEMPTS:
                log.error("model call failed after %d attempts (%s)", MAX_ATTEMPTS, type(exc).__name__)
                raise
            backoff = 2 ** (attempt - 1)
            log.warning(
                "model call attempt %d/%d failed (%s); retrying in %ds",
                attempt, MAX_ATTEMPTS, type(exc).__name__, backoff,
            )
            time.sleep(backoff)
    raise RuntimeError("unreachable: loop returns or raises")


def build_prompt(event: dict[str, Any], stats: dict[str, Any]) -> str:
    """The per-event fact block the model reasons over.

    A curated JSON subset (not the raw message) so the model sees exactly the attribution-relevant
    signals — location, depth, focal mechanism, and the nearby-cluster stats — and nothing else.
    """
    facts = {
        "place": event.get("place"),
        "latitude": event.get("lat"),
        "longitude": event.get("lon"),
        "depth_km": event.get("depth"),
        "magnitude": event.get("mag"),
        "magnitude_type": event.get("mag_type"),
        "num_stations": event.get("num_stations"),
        "depth_error_km": event.get("depth_error_km"),
        "horizontal_error_km": event.get("horizontal_error_km"),
        "focal_mechanism": event.get("focal_mechanism"),
        "nearby_recent": stats,
    }
    return json.dumps(facts, indent=2, sort_keys=True)


def _extract_json(text: str) -> str | None:
    """Return the first complete {...} block in `text`, or None.

    Models wrap JSON in prose or code fences; we scan for the first '{' and track brace depth to the
    matching '}', so a leading sentence or trailing note doesn't break parsing. (Braces inside a
    string value could still fool the counter — rare, and it just triggers the fallback.)
    """
    start = text.find("{")
    if start == -1:
        return None
    depth = 0
    for i in range(start, len(text)):
        if text[i] == "{":
            depth += 1
        elif text[i] == "}":
            depth -= 1
            if depth == 0:
                return text[start : i + 1]
    return None


def _parse(raw: str) -> RiskBrief | None:
    """Validate the model's text at the RiskBrief boundary. None on anything that doesn't fit."""
    blob = _extract_json(raw)
    if blob is None:
        return None
    try:
        return RiskBrief.model_validate_json(blob)
    except ValidationError:
        return None


def _fallback() -> RiskBrief:
    """A safe, schema-valid brief for when the model never produced usable output."""
    return RiskBrief(
        label="uncertain",
        brief="Automated attribution unavailable — the model response could not be parsed.",
        is_sequence=False,
        confidence=0.0,
    )


def reason(event: dict[str, Any], conn: psycopg.Connection) -> tuple[RiskBrief, str]:
    """Attribute one event. Returns (brief, status).

    Loop: call the model, extract+validate at the RiskBrief boundary; on a parse failure retry with
    a repair instruction; if attempts run out, fall back to a template brief at 'unclassified'. On a
    valid brief, the confidence branch chooses the outcome: below threshold -> 'needs_review' (a
    different path, human eyes), otherwise 'briefed'.
    """
    lat, lon = event.get("lat"), event.get("lon")
    if lat is not None and lon is not None:
        stats = db.nearby_stats(conn, lat, lon, CLUSTER_RADIUS_KM, CLUSTER_DAYS, event["id"])
    else:
        stats = {"count": 0, "max_mag": None, "min_depth_km": None, "avg_depth_km": None}

    prompt = build_prompt(event, stats)
    user = prompt
    for attempt in range(1, PARSE_ATTEMPTS + 1):
        brief = _parse(call_model(user))
        if brief is not None:
            status = "needs_review" if brief.confidence < CONFIDENCE_THRESHOLD else "briefed"
            return brief, status
        log.warning(
            "unparseable model output for id=%s (attempt %d/%d); %s",
            event.get("id"), attempt, PARSE_ATTEMPTS,
            "repairing" if attempt < PARSE_ATTEMPTS else "falling back to unclassified",
        )
        user = prompt + "\n\n" + REPAIR
    return _fallback(), "unclassified"
