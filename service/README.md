# service — reasoning worker + serve

Consumes the `quakes.filtered` topic, reasons over each event, and UPSERTs the result into the
Postgres `briefs` table (flipping `status` → `briefed`). A separate read-only FastAPI process serves
the results.

For the end-to-end data flow and how each stage fits together, see
[`docs/DETAILS.md`](../docs/DETAILS.md).

- `worker.py` — the consumer loop. Manual offset commit **after** the DB write, so a crash
  reprocesses rather than drops (at-least-once; the UPSERT is idempotent).
- `reason.py` — `reason(event) -> (RiskBrief, status)`: the route → fetch nearby → LLM → parse →
  fallback → confidence-branch loop. Degrades to a template brief (`unclassified`) on unparseable
  output rather than crashing; routes valid-but-low-confidence briefs to `needs_review`.
- `serve.py` — read-only FastAPI: `GET /briefs`, `GET /briefs/{id}`, and an HTML index at `/`.
  Holds no API key and no broker connection, so it's read-only by construction.
- `models.py` — `RiskBrief`, the Pydantic validation boundary for model output.
- `db.py` — the idempotent UPSERT (writes model columns + `status='briefed'`; race-safe with
  Connect's event-only sink).
- `test_reason.py` — offline guard on the parse → fallback → confidence branch (no key/network/DB).

Runs as the `service` container (see the root `docker-compose.yml`); build with
`docker compose build service`. Config via env: `REDPANDA_BROKERS`, `QUAKES_TOPIC`,
`CONSUMER_GROUP`, `DATABASE_URL`.

## Local dev environment (for your editor / linting)

The app runs in Docker, but your editor needs a local virtualenv with the deps installed to resolve
imports (otherwise everything is red-underlined). Set one up with [uv](https://docs.astral.sh/uv/):

```bash
cd service
uv venv                              # creates ./.venv (gitignored) on Python 3.12
uv pip install -r requirements.txt   # installs the same pinned deps the image uses
```

Then point your editor at the interpreter `service/.venv/bin/python`:
- **VS Code** — it usually auto-detects `.venv`; otherwise *Python: Select Interpreter* → that path.
- **PyCharm** — *Settings → Project → Python Interpreter → Add → Existing* → that path.

`requirements.txt` is the single source of truth — the Docker image installs the same file, so the
venv matches what actually runs. Re-run `uv pip install -r requirements.txt` after changing it.
