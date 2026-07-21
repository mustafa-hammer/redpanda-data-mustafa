# System details

How the pipeline works, stage by stage: the data flow, the status lifecycle, and the invariants. For
run/config instructions see the [README](../README.md); for inspection commands and
component-by-component manual test recipes see [MANUAL_TESTING.md](./MANUAL_TESTING.md).

## The whole pipeline at a glance

```
 USGS all_hour.geojson
        │  poll ~15m (one GeoJSON doc, features[] array)
        ▼
 ┌──────────────────────────────── Redpanda Connect ────────────────────────────────┐
 │  unroll → filter → reshape (epoch→ISO) → enrich (per-event detail) → validate     │
 └───────────────┬───────────────────────────────────────────────┬──────────────────┘
      valid      │                                       invalid  │ (schema / processing error)
                 │ fan out (at-least-once)                        ▼
        ┌────────┴─────────┐                            quakes.rejected  (dead-letter topic,
        ▼                  ▼                             annotated with dlq_reason)
  quakes.filtered     Postgres `briefs`
    (Kafka topic)      row @ status='pending'
        │                  ▲
        │ consume          │ UPSERT model columns + status
        ▼                  │
 ┌──────────────── Reasoning worker (Python) ────────────────┐
 │  route → assemble → Anthropic call → parse → fallback →   │
 │  confidence branch   → (brief, status)                    │
 └───────────────────────────────────────────────────────────┘
                           │
                           ▼
                 Postgres `briefs`  ──────▶  Serve (FastAPI, read-only)
                  (the store)                GET /briefs · /briefs/{id} · /  (HTML)
```

Two independent writers touch a `briefs` row: **Connect** writes the event fields (`status='pending'`),
the **worker** writes the model columns and the outcome `status`. They own disjoint columns, keyed on
the USGS event id, so neither clobbers the other. **Serve only reads.**

Files: [`connect/connect.yaml`](../connect/connect.yaml), [`db/schema.sql`](../db/schema.sql),
[`service/worker.py`](../service/worker.py), [`service/reason.py`](../service/reason.py),
[`service/serve.py`](../service/serve.py).

---

## Stage 1: Ingest & transform (Redpanda Connect)

Connect does the plumbing *and all enrichment*. No model calls here.

```
 http_client input: body-less GET of all_hour.geojson (User-Agent set)
        │  one GeoJSON doc
        ▼
 unroll features[] ──▶ one message per earthquake
        │
        ▼
 filter    drop non-"earthquake" types and null / sub-threshold magnitudes (MAG_THRESHOLD)
        │  (one combined condition, since chained filters would resurrect dropped messages)
        ▼
 reshape   project a clean schema; epoch-ms → ISO 8601 (so TIMESTAMPTZ accepts it)
        │
        ▼
 dedupe    key on id + updated: identical re-polls dropped BEFORE the fetch below; genuine
        │  revisions (new updated) pass through to enrich
        ▼
 enrich    branch: body-less GET of the event's `detail` URL, merge Tier-2 fields
        │  (mag_type, depth/horizontal error, num_stations, focal_mechanism);
        │  a fetch failure degrades every field to null, not dropping the event
        ▼
 validate  json_schema against connect/quakes.schema.json (the data contract)
        │
   ┌────┴─────────────┐
 valid              errored
   │                   │
   ▼                   ▼
 fan out          quakes.rejected  (+ dlq_reason, dlq_received_at)
```

Why body-less GETs: USGS sits behind CloudFront, which 403s a GET that carries a request body. Both
the feed poll and the per-event detail fetch send an empty body with the URL in metadata.

**Rule: Connect is the only enrichment layer.** Anything the worker/reasoning needs downstream is
extracted here as a specific typed field; the worker never fetches or enriches.

---

## Stage 2: Store (Postgres `briefs`)

One row per USGS event id. Connect's sink UPSERTs on the valid path:

```
 INSERT event fields ... status='pending'
 ON CONFLICT (id) DO UPDATE SET <event fields>, updated_at=now()
        └─ refreshes event fields when USGS revises an event,
           but never touches the model columns / status the worker owns
```

`status` defaults to `'pending'` so a durable row exists *before* the model runs. That lets a
cold-start or worker failure self-heal on a later poll instead of losing the event.

**Rule: the store holds only reasoning-relevant data** (plus operational columns: id, status,
timestamps). No grab-bag columns.

---

## Stage 3: Reason (the worker)

The worker consumes `quakes.filtered` and, per message, runs a small multi-step loop. Offsets are
committed **only after** the DB write, so a crash reprocesses rather than drops (at-least-once; the
idempotent UPSERT makes reprocessing harmless).

```
 poll message ──▶ json.loads
        │
        ▼
 route(event)                       cost control, before any model spend
   mag ≥ REASON_MAG_THRESHOLD?  ──yes──▶ proceed
     │no
   in an active nearby cluster? ──yes──▶ proceed
     │no
     ▼
   mark_skipped  (status='skipped')  ──▶ commit ──▶ next
        │ proceed
        ▼
 reason(event, conn):
   nearby_stats(store) ──▶ build_prompt(event + detail fields + cluster stats)
        │
   ┌────┴──────────  loop up to REASON_PARSE_ATTEMPTS  ──────────┐
   │  call_model  (Anthropic, retried on transient API errors)   │
   │       │                                                     │
   │  _parse: extract first {...} → validate as RiskBrief        │
   │   ┌────┴─────┐                                              │
   │ valid      None (no JSON / bad label / bad confidence)      │
   │   │           └──▶ append repair instruction, retry ────────┘
   │   ▼
   │  confidence < REASON_CONFIDENCE_THRESHOLD ?
   │    ├─ yes ─▶ (brief, 'needs_review')
   │    └─ no  ─▶ (brief, 'briefed')
   │
   └── attempts exhausted ─▶ (_fallback template, 'unclassified')
        │
        ▼
 upsert_brief(event, brief, status)  ──▶ commit offset  ──▶ next
        └─ ON CONFLICT (id) writes model columns + status only (Connect's event fields untouched)
```

### What the model reasons over

`build_prompt` hands the model a curated fact block (not the raw message), just the
attribution-relevant signals:

| Signal | Source | Why it matters (natural vs. induced) |
|---|---|---|
| place, latitude, longitude | Connect reshape | Is this a known induced region (Permian Basin, The Geysers, Oklahoma)? |
| depth (km) | Connect reshape | Induced events skew shallow (~< 5–10 km); deep events are almost always tectonic. |
| magnitude, magnitude type | Connect reshape + detail | Severity and event character. |
| focal_mechanism (strike/dip/rake) | Connect detail enrichment | Faulting style, when present (~ M4+). |
| depth/horizontal error, num_stations | Connect detail enrichment | Location quality: thin or uncertain detail should lower confidence. |
| nearby_recent {count, max_mag, min_depth_km, avg_depth_km} | worker query over the store | Clustering: dense shallow swarms point to inducement or an ongoing sequence. |

Everything except the last row is already on the topic message; Connect did the enrichment.
`nearby_recent` is the one input the **worker** computes itself, by querying prior rows in the store
(within `CLUSTER_RADIUS_KM` / `CLUSTER_DAYS`). It's the clustering context the feed can't give you,
and the only "gathering" the worker does: it reads the store, never fetching or enriching externally.

The `RiskBrief` boundary (`service/models.py`) is where untrusted model text becomes trusted data:
a closed `label` set and a `0–1` confidence, an extract-first-`{...}` parse, a repair retry, and a
template fallback. Malformed output degrades to `unclassified` instead of crashing the worker or
writing a null/garbage row. This is the logic the one required test guards
([`service/test_reason.py`](../service/test_reason.py)).

Grounding for the natural-vs-induced call is the model's own world knowledge (no in-repo region
table); the prompt asks it to name the region and lower confidence when unsure, and the confidence
branch routes shaky calls to `needs_review`.

---

## Stage 4: Serve (read-only)

A separate FastAPI process reads the store and nothing else:

```
 GET /briefs?limit=&status=  ──▶ SELECT ... ORDER BY event_time DESC LIMIT ...   (JSON)
 GET /briefs/{id}            ──▶ SELECT ... WHERE id = ...  (404 if absent)      (JSON)
 GET /                       ──▶ same recent list, rendered as an HTML table     (HTML)
```

The serve container is handed `DATABASE_URL` (and `ANTHROPIC_MODEL` as a display label) but **no
`ANTHROPIC_API_KEY` and no broker**, so the read path cannot call the model or produce to the topic.
Reasoning is the worker's job; serve only reads the store.

---

## Status lifecycle

```
 pending ──▶ skipped        (routing: not worth a model call)
   (Connect) ──▶ briefed        (attributed, confident)
             ──▶ needs_review   (attributed, but below the confidence threshold)
             ──▶ unclassified   (model output unusable after retries → template brief)
```

`pending` is written by Connect; every other status is a worker outcome. A row stays `pending` until
the worker reaches it. It stays there indefinitely while the worker is down, or while it runs
keyless (no `ANTHROPIC_API_KEY`): in that mode the worker holds the backlog un-committed and reasons
over it once a key is set and it restarts.

---

## Invariants worth knowing

- **Idempotent, id-keyed UPSERT.** Re-processing the same event is safe; USGS revisions overwrite
  event fields without clobbering a written brief.
- **Commit-after-write.** The worker commits the Kafka offset only after a successful DB write,
  giving at-least-once delivery. Running keyless (no API key) it commits nothing, holding the backlog
  un-acked for a keyed restart rather than advancing past events it never reasoned over.
- **Disjoint writers.** Connect owns event columns; the worker owns model columns + status. `ON
  CONFLICT` clauses are scoped so they never overwrite each other.
- **Clean read seam.** Serve holds no API key and no broker, so it's read-only by construction.
- **Failure isolation.** Contract violations go to `quakes.rejected` (inspectable); a bad model
  response degrades to `unclassified`; a fetch failure in Connect degrades Tier-2 fields to null.
  None of these drop the event or crash the pipeline.
