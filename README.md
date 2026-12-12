# AgentInfra

Workers fail. Agents continue.

AgentInfra is an experimental execution platform for long-running tool-using agents.
The local runtime runs a bounded Terraform fixture audit with a deterministic mock provider.

## Local quickstart

Use Python 3.12 and uv.

```sh
uv sync --locked --python 3.12
make lint
make test
make demo-local
.venv/bin/agentinfra demo --fixture unsafe --provider mock --output ./out/report.json
```

The demo writes JSON run records with structured reports. The safe fixture has no
findings. The unsafe fixture yields `SSH_OPEN_WORLD` and
`S3_PUBLIC_ACCESS_BLOCK_DISABLED`, both referencing `main.tf.json` in the selected fixture.
Run metadata identifies the provider and terminal reason. Mock runs carry no token usage.

The CLI works offline and needs no credentials. Export settings from
[.env.example](.env.example) to override defaults. The demo reads only bundled synthetic
Terraform JSON. It performs static checks without invoking Terraform. The optional
Responses adapter is exercised with mocked HTTP. The demo keeps execution state in memory.

## Durable local execution

```sh
.venv/bin/agentinfra submit --fixture unsafe --request-id audit-1
.venv/bin/agentinfra worker --once
.venv/bin/agentinfra status RUN_ID
.venv/bin/agentinfra events RUN_ID
.venv/bin/agentinfra report RUN_ID
```

Replace `RUN_ID` with the ID from `submit`. Use a new request ID for a new run.
Repeating a request ID with the same inputs returns its existing run ID. Set
`AGENTINFRA_DATA_DIR` to change the default storage directory, `out/state`.

SQLite stores the cursor, committed steps, model attempt reservations, and
synthetic effect receipts. Reports and step outputs are stored by SHA-256 and
verified when read. If a worker is killed, another polling worker on the same
data directory can take over when the run lease and queue visibility expire.
An interrupted model attempt still counts against its budget.

## Local queue and API

Run `.venv/bin/agentinfra worker` in two terminals to process local jobs
concurrently. Workers claim one job at a time and stop at a committed boundary
on SIGTERM. Run `.venv/bin/agentinfra reconcile` to retry pending dispatch or
inspect dead-letter state. Polling workers also run bounded reconciliation.

The SQLite queue and run state use separate databases. Dispatch retries can
produce duplicate deliveries. The run lease and fencing epoch prevent stale
workers from advancing a committed step or applying a second synthetic effect.
The queue models local redelivery and dead letters.

Run `.venv/bin/agentinfra serve --port 8000` for the HTTP API on `127.0.0.1`.
Send `POST /runs` with an `Idempotency-Key` header and a JSON body such as
`{"fixture":"unsafe"}`. Use `GET /runs/{id}`, `GET /runs/{id}/events`, and
`GET /runs/{id}/report` to inspect the run. The API submits jobs and a separate
worker processes them.
