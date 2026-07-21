"""The one required test: the reasoning service's riskiest seam.

Assessment §5 asks for one real test of "the dirty-output parse, the fallback, the branching" that
fails if that logic breaks. That seam is the RiskBrief boundary in reason.py — where untrusted,
non-deterministic model text becomes trusted rows. A regression here is silent and costly (null /
garbage rows, or a throw that reprocesses a poison message forever), so it's the thing worth a test.

Fully offline: reason.call_model (the Anthropic call) and reason.db.nearby_stats (the DB) are
monkeypatched, so the canned strings below drive reason.py's parse -> repair -> fallback /
confidence path directly — no model, no network, no Postgres.
"""

import pytest

import reason
from models import RiskBrief

EVENT = {
    "id": "test1",
    "place": "25 km SW of Garden City, Texas",
    "lat": 31.7,
    "lon": -101.6,
    "depth": 6.2,
    "mag": 3.1,
}

GOOD_JSON = '{"label": "induced-injection", "brief": "ok", "is_sequence": true, "confidence": 0.9}'


@pytest.fixture(autouse=True)
def _no_db(monkeypatch):
    # reason() queries the store for nearby-cluster stats before building the prompt; stub it so no
    # DB is needed. The value doesn't affect the parse/fallback/branch paths under test.
    monkeypatch.setattr(
        reason.db,
        "nearby_stats",
        lambda *a, **k: {"count": 0, "max_mag": None, "min_depth_km": None, "avg_depth_km": None},
    )


def _fixed_model(monkeypatch, text):
    """Make every model call return the same canned response."""
    monkeypatch.setattr(reason, "call_model", lambda user: text)


# --- 1. Parse boundary: only well-formed, in-contract JSON survives --------------------------

FENCED = "Here is my answer:\n```json\n" + GOOD_JSON + "\n```\nHope that helps!"


@pytest.mark.parametrize("raw", [GOOD_JSON, FENCED], ids=["clean", "prose+fenced"])
def test_parse_accepts_clean_and_wrapped(raw):
    # Prose/code-fence wrapping is normal model output; the first {...} block is extracted.
    brief = reason._parse(raw)
    assert isinstance(brief, RiskBrief)
    assert brief.label == "induced-injection"


@pytest.mark.parametrize(
    "raw",
    [
        "I can't answer that.",  # no JSON at all
        '{"label": "wastewater", "brief": "x", "is_sequence": false, "confidence": 0.5}',  # off-contract label
        '{"label": "natural", "brief": "x", "is_sequence": false, "confidence": 1.7}',  # confidence > 1
        '{"label": "natural", "brief": "x", "is_sequence": false, "confidence": "high"}',  # wrong type
        '{"label": "natural", "brief": "x", "is_sequence": false',  # truncated JSON
    ],
    ids=["no-json", "bad-label", "conf-out-of-range", "wrong-type", "truncated"],
)
def test_parse_rejects_dirty(raw):
    assert reason._parse(raw) is None


# --- 2. Fallback: unparseable output never throws or writes null; it degrades to unclassified -

def test_fallback_on_unparseable(monkeypatch):
    _fixed_model(monkeypatch, "total garbage, no json here")
    brief, status = reason.reason(EVENT, conn=None)  # must not raise
    assert status == "unclassified"
    assert isinstance(brief, RiskBrief)  # a real brief, not None/garbage
    assert brief.label == "uncertain"
    assert brief.confidence == 0.0
    assert brief.is_sequence is False
    assert brief.brief  # non-empty template text


# --- 3. Confidence branch: a valid brief routes by confidence --------------------------------

def test_high_confidence_briefed(monkeypatch):
    _fixed_model(monkeypatch, GOOD_JSON)  # confidence 0.9
    brief, status = reason.reason(EVENT, conn=None)
    assert status == "briefed"
    assert brief.label == "induced-injection"


def test_low_confidence_needs_review(monkeypatch):
    _fixed_model(
        monkeypatch,
        '{"label": "uncertain", "brief": "thin evidence", "is_sequence": false, "confidence": 0.2}',
    )
    brief, status = reason.reason(EVENT, conn=None)
    assert status == "needs_review"  # below the 0.5 default threshold -> a different outcome
    assert brief.confidence == 0.2


# --- 4. Repair loop: a dirty first reply is retried, and a valid second reply wins ------------

def test_repair_then_success(monkeypatch):
    calls = {"n": 0}

    def flaky(user):
        calls["n"] += 1
        return "nope, not json" if calls["n"] == 1 else GOOD_JSON

    monkeypatch.setattr(reason, "call_model", flaky)
    brief, status = reason.reason(EVENT, conn=None)
    assert status == "briefed"
    assert calls["n"] == 2  # one repair retry, then success
