# Manual Testing Guide

How to exercise each piece of the pipeline by hand and confirm it behaves. This complements the one
automated test (the reasoning service's dirty-output/fallback test in `service/test_reason.py`).
Everything here runs against the local `docker compose` stack.

Pipeline under test:

```
USGS feed ──▶ Connect ──▶ quakes.filtered ──▶ worker ──▶ Postgres (briefs) ──▶ serve (FastAPI)
  (poll)    (filter/reshape/     (topic) │    (reason +                          (read-only :8000)
             enrich/validate)            │     UPSERT)
                                         └──▶ quakes.rejected (DLQ)
```

Two things to know before you start:

- **The store ships seeded.** On the first `docker compose up` (empty volume), `db/seed.sql` loads 8
  sample rows covering every status (`briefed`, `needs_review`, `skipped`, `unclassified`,
  `pending`). They are real historical USGS ids written with `ON CONFLICT DO NOTHING`, so a live poll
  never touches them, and they won't recur in the `all_hour` feed. Every `briefs` query below sees
  them, so tell pipeline-produced rows apart by id (live events appear as new ids) or by `updated_at`
  (seed rows carry their captured 2026-07-17/18 timestamps). To start empty, delete `db/seed.sql`,
  then `docker compose down -v` and `up`.
- **Reasoning needs an API key.** With `ANTHROPIC_API_KEY` set, the worker attributes events. Without
  it the worker runs keyless: it leaves routed-in events at `pending` and commits no offsets
  (covered in §5). §4, the skip check, and the §7 smoke test all assume a key is set.

---

## 0. Bring the stack up

Config is via `.env` (no shell-prefix overrides). To see events flow, set a low magnitude threshold:
the past-hour feed is usually all small quakes.

```bash
cp .env.example .env          # if you haven't
# in .env:
#   MAG_THRESHOLD=0.1          so events clear the Connect filter
#   REASON_MAG_THRESHOLD=1.5   so the worker reasons on them instead of skipping
#   ANTHROPIC_API_KEY=sk-...   required for §4 / §6 / §7 (leave it unset to try §5)
docker compose up -d --build
docker compose ps             # redpanda + postgres 'healthy'; connect, service, serve 'Up'
```

Handy throughout (the numbered sections use these):

```bash
BROKER="docker compose exec -T redpanda rpk"
PSQL="docker compose exec -T postgres psql -U quakes -d quakes"
```

---

## 1. Connect ingest → `quakes.filtered`

**What it should do:** poll the feed, drop non-earthquakes and null/sub-threshold magnitudes, dedupe
re-polls, reshape to a clean schema (epoch-ms → ISO), enrich each event from its `detail` URL, and
produce to the topic.

```bash
# Events landing on the topic, keyed by event id
$BROKER topic consume quakes.filtered --offset start
```

Check each guarantee:

- **Reshape:** every value has `time`/`updated` as ISO strings (not epoch numbers), `lon`/`lat`/
  `depth` populated, and a `detail` URL.
- **Filter:** no record has `mag` below your threshold, and every `type` is an earthquake (no
  `"quarry blast"`).
- **Enrich:** each record carries the Tier-2 detail fields (`mag_type`, `depth_error_km`,
  `horizontal_error_km`, `num_stations`, `focal_mechanism`), `null` where the detail feed doesn't
  supply them (small quakes rarely have a focal mechanism).
- **Dedupe:** the topic doesn't grow on re-polls of unchanged events:
  ```bash
  $BROKER topic describe quakes.filtered -p   # note HIGH-WATERMARK
  # wait one POLL_INTERVAL, run again → unchanged unless USGS published new/revised events
  ```

---

## 2. Data contract + dead-letter topic

**What it should do:** validate each reshaped record against `connect/quakes.schema.json`, and route
any violation (or processing error) to `quakes.rejected` annotated with the reason.

In normal operation `quakes.rejected` doesn't exist (nothing fails). To force the path, tighten the
contract so every record fails, then watch them divert:

```bash
# 1. Add a bogus required field to connect/quakes.schema.json:
#      "required": [ ..., "__force_dlq__" ],
# 2. Reload connect and watch the DLQ:
docker compose up -d --force-recreate connect
$BROKER topic consume quakes.rejected --offset start
#    → each record carries "dlq_reason": "(root) __force_dlq__ is required" and "dlq_received_at"
# 3. Revert the schema edit and recreate connect again.
docker compose up -d --force-recreate connect
```

> Note: the contract runs inside Connect, before the topic. You can't test it by producing onto
> `quakes.filtered` (that's already past it). Producing a bad record onto the topic tests the
> *worker's* handling instead (see §4).

---

## 3. Postgres UPSERT sink (Connect → `briefs`)

**What it should do:** UPSERT every valid event into `briefs` at `status='pending'` (model columns
NULL), idempotently, without clobbering a brief the worker already wrote.

### Look at the `briefs` table

Three ways, easiest first:

```bash
# 1. Interactive psql shell (best for poking around; no per-query quoting)
docker compose exec postgres psql -U quakes -d quakes
#    then, at the psql prompt:
#      select * from briefs limit 5;
#      \d briefs        -- table shape (columns/types/indexes)
#      \x               -- toggle expanded rows (handy once brief text gets long)
#      \q               -- quit

# 2. One-off query from the host (scriptable; note -T and -c)
$PSQL -c "select id, status, label, confidence, left(brief,60) as brief from briefs order by updated_at desc limit 20;"
```

3. **GUI client** (TablePlus / DBeaver / pgAdmin): Postgres is published on `localhost:5432`; connect
   with database/user/password `quakes` / `quakes` / `quakes`. Easiest for browsing and sorting.

The 8 seeded rows are always present (see the intro), so the checks below key off freshly ingested
rows (recent `event_time` / `created_at`).

### Observing `pending` rows

The worker briefs rows within a second when a key is set, so **stop it first** to observe the
`pending` state:

```bash
docker compose stop service
docker compose up -d --force-recreate connect     # reset the dedupe cache → re-poll into a fresh view
$PSQL -c "select id, round(mag::numeric,1) mag, place, status, brief is null pending_brief from briefs order by event_time desc limit 10;"
#   → freshly ingested rows at status='pending', model columns NULL (seed rows sort below by event_time)
```

- **Idempotency:** recreate connect again; row count stays stable, no duplicate-key errors.
- **Brief not clobbered on re-poll:** mark a freshly ingested row as briefed, then re-poll. Pick the
  newest `pending` row so you hit a live-ingested event (a seed row would never be re-polled):
  ```bash
  $PSQL -c "update briefs set brief='KEEP ME', status='briefed', confidence=0.9
            where id=(select id from briefs where status='pending' order by created_at desc limit 1);"
  docker compose up -d --force-recreate connect      # resets dedupe cache → re-UPSERTs everything
  $PSQL -c "select id, status, brief, confidence, updated_at>created_at refreshed from briefs where brief='KEEP ME';"
  #   → brief/status/confidence preserved; refreshed=t (event fields + updated_at were refreshed)
  ```

Re-start the worker when done: `docker compose start service`.

---

## 4. Reasoning worker (`quakes.filtered` → `briefs`)

**Requires `ANTHROPIC_API_KEY`.** Without a key the worker runs keyless and leaves events at
`pending` without committing (see §5), so these steps won't produce briefs.

**What it should do:** consume the topic, route each event (cheap ones are skipped without a model
call), attribute the rest via the Anthropic API, validate the output at the `RiskBrief` boundary
(fall back to a template on unparseable output), and UPSERT the result with an outcome status,
committing the offset only after the DB write.

```bash
docker compose logs -f service    # one structured line per event: "reasoned id=... label=... status=..."
$PSQL -c "select status, count(*) from briefs group by status;"   # counts include the 8 seeded rows
```

**Inject a synthetic event** (deterministic; doesn't wait on USGS). It goes straight to the topic,
bypassing Connect, so the row appears only once the worker writes it:

```bash
MSG='{"id":"manual-1","mag":4.2,"place":"MANUAL test","time":"2026-07-16T22:00:00.000Z","updated":"2026-07-16T22:00:00.000Z","lon":-120.0,"lat":36.0,"depth":5.0,"detail":"https://example.com/x","title":"M 4.2 MANUAL","review_status":"reviewed"}'
echo "$MSG" | $BROKER topic produce quakes.filtered -k manual-1
$PSQL -c "select id, status, label, round(confidence::numeric,2) conf, left(brief,60) brief from briefs where id='manual-1';"
#   → one row; status is briefed | needs_review | unclassified (mag 4.2 clears routing, so it's reasoned)
```

(The `detail` URL isn't fetched here; Connect does enrichment, not the worker, so a placeholder is
fine.)

**Skip routing** (deterministic, no model call): a small, isolated event doesn't clear the magnitude
bar or sit in a nearby cluster, so the worker marks it `skipped`:

```bash
MSG_SKIP='{"id":"manual-skip","mag":0.9,"place":"MIDDLE OF NOWHERE","time":"2026-07-16T22:05:00.000Z","updated":"2026-07-16T22:05:00.000Z","lon":0.0,"lat":0.0,"depth":10.0,"detail":"https://example.com/x","title":"M 0.9","review_status":"automatic"}'
echo "$MSG_SKIP" | $BROKER topic produce quakes.filtered -k manual-skip
$PSQL -c "select id, status from briefs where id='manual-skip';"   # → skipped (no model call)
```

For the `needs_review` (low-confidence) and `unclassified` (unparseable) outcomes, see the offline
automated test (`service/test_reason.py`), which drives them deterministically with canned model
output instead of depending on what a live model returns.

**Poison message** (worker should log and commit past it, not stall). Works with or without a key,
because the parse failure is handled before reasoning:

```bash
echo 'not json' | $BROKER topic produce quakes.filtered -k bad-1
docker compose logs service --tail 5     # → "skipping unparseable message ..."  (no row written)
```

**Crash-resume** (nothing dropped; offsets commit after the write):

```bash
docker compose stop service
echo "$MSG" | $BROKER topic produce quakes.filtered -k manual-1   # queue one event while the worker is down
$BROKER group describe quake-reasoner | grep TOTAL-LAG            # → 1
docker compose start service
$BROKER group describe quake-reasoner | grep TOTAL-LAG            # → 0 (caught up, after the DB write)
```

Kill it hard mid-run to prove uncommitted messages reprocess: `docker compose kill service`.

**Reprocessing is idempotent** (rewind the group; re-briefing causes no dup-key errors):

```bash
docker compose stop service
$BROKER group seek quake-reasoner --to start
docker compose start service      # re-reasons the backlog cleanly (real model calls, so this spends tokens)
```

---

## 5. Keyless mode → reprocess when a key is added

**What it should do:** with no API key the worker can't attribute events, so it holds the backlog
instead of dropping it. Events stay `pending` (Connect wrote those rows) and the worker commits no
offsets. Add a key and restart, and it reasons over everything it held.

```bash
# 1. Ensure ANTHROPIC_API_KEY is unset/empty in .env, then recreate the worker.
docker compose up -d --force-recreate service
docker compose logs service --tail 10    # → "reasoning disabled ... 'pending'"; per event: "pending id=... (no API key)"

# 2. Let a few events flow (MAG_THRESHOLD low). Connect writes pending rows:
$PSQL -c "select status, count(*) from briefs group by status;"   # live rows at 'pending'

# 3. The worker committed NOTHING: offsets don't advance, so lag stays > 0 and does not drain:
$BROKER group describe quake-reasoner | grep TOTAL-LAG            # → non-zero, holding

# 4. Now set ANTHROPIC_API_KEY in .env and recreate the worker.
docker compose up -d --force-recreate service

# 5. The held backlog is reprocessed: pending rows flip to briefed/skipped/..., lag drains to 0.
$BROKER group describe quake-reasoner | grep TOTAL-LAG            # → 0
$PSQL -c "select status, count(*) from briefs group by status;"
```

This is the self-heal: nothing that arrived while keyless is lost. Committing offsets in keyless mode
would instead strand those events at `pending` forever.

---

## 6. Serve layer (read-only API)

**What it should do:** serve the `briefs` store over HTTP on `:8000` and nothing else. It holds
`DATABASE_URL` but no `ANTHROPIC_API_KEY` and no broker, so the read path can't call the model or
touch Kafka. The seeded rows make every endpoint non-empty from the first `up`.

```bash
# JSON list, newest first
curl -s localhost:8000/briefs | jq 'length'
curl -s "localhost:8000/briefs?limit=5" | jq '.[] | {id, status, label}'

# Filter by status
curl -s "localhost:8000/briefs?status=briefed&limit=5" | jq '.[].id'
curl -s "localhost:8000/briefs?status=needs_review" | jq '.[].id'

# One brief by id (use a seeded id), and the 404 path
curl -s localhost:8000/briefs/nc75398606 | jq '{id, label, status}'
curl -si localhost:8000/briefs/does-not-exist | head -1     # → HTTP/1.1 404 Not Found

# HTML index, with a legend explaining the columns
open http://localhost:8000/
```

Confirm the clean read seam (the container has neither a key nor a broker):

```bash
docker compose exec -T serve printenv | grep -E 'ANTHROPIC_API_KEY|REDPANDA_BROKERS' || echo "no API key, no broker (as expected)"
```

---

## 7. End-to-end smoke test

From a clean slate, the whole stack should come up and brief real events. Needs `ANTHROPIC_API_KEY`
set and a low threshold; give it time for a poll, enrichment, and reasoning.

```bash
docker compose down -v && docker compose up -d --build
# wait for a USGS poll + per-event detail enrichment (rate-limited) + reasoning
sleep 60
```

The 8 seeded rows are present immediately, so a bare `status` count doesn't prove the pipeline ran.
Prove a *new* (non-seed) event was reasoned by looking for rows the worker wrote just now:

```bash
$PSQL -c "select id, status, label, round(confidence::numeric,2) conf from briefs
          where status in ('briefed','needs_review','unclassified')
            and updated_at > now() - interval '5 minutes'
          order by updated_at desc;"
# Or watch the worker attribute events live:
docker compose logs service | grep 'reasoned id=' | tail
```

If the past hour's feed has no event that clears `REASON_MAG_THRESHOLD` (and no cluster), everything
routes to `skipped`; inject `manual-1` from §4 to force a briefed row.

---

## Reference: inspection commands

```bash
# Topics & consumer group
docker compose exec redpanda rpk topic list
docker compose exec redpanda rpk topic describe quakes.filtered -p   # offsets / high-watermark
docker compose exec redpanda rpk group describe quake-reasoner       # committed offset & lag

# Store
docker compose exec postgres psql -U quakes -d quakes -c "\d briefs"   # table shape
docker compose exec postgres psql -U quakes -d quakes -c "select id, status, brief, confidence, updated_at from briefs order by updated_at desc limit 10;"

# Serve
curl -s localhost:8000/briefs | jq 'length'
open http://localhost:8000/

# Logs
docker compose logs -f service        # worker
docker compose logs connect           # ingest / DLQ routing
```

Notes: `watch` isn't installed on macOS by default (`brew install watch`, or re-run the query).
Injected `manual-*` / `bad-*` rows are real; `docker compose down -v` clears them.
