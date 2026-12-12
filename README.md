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

## Local AWS integration

The Compose stack uses Boto3 with DynamoDB, SQS, and S3 on the official AWS
Emulator. The API and emulator ports are published on loopback. The app supplies
emulator-only credentials, requires all three endpoints, and checks the origin
before sending each request. The local emulator disables authentication and
telemetry. The SDK accepts the self-signed certificate on permitted local origins
in emulator mode. Set `AGENTINFRA_EMULATOR_CA_BUNDLE` to verify a local CA.

```sh
scripts/emulator-package
docker compose up --build -d
curl -fsS http://127.0.0.1:8000/runs \
  -H 'Idempotency-Key: demo-aws-1' -H 'Content-Type: application/json' \
  -d '{"fixture":"unsafe"}'
```

DynamoDB stores checkpoints and fencing state, SQS redelivers work, and S3 stores
content-addressed artifacts. The reconciler repairs pending sends. SQS cannot
confirm that a run has no other live delivery, so a dead-letter observation
alone does not fail the run before its deadline.

Run `scripts/test-emulator` after the locked Python install to verify the SDK
operations and a worker kill in a separate Compose project. The emulator keeps
state in memory. Keep it running across worker replacement, and expect emulated
data to be lost on `docker compose down`. The package script checks the exact
x86-64 RPM checksum and accepts a local copy if the public release URL changes.

## AWS deployment definitions

The separate [ECR bootstrap](infrastructure/bootstrap) and
[ECS runtime](infrastructure/runtime) configurations can be formatted and
validated without an AWS account. Run `scripts/deploy validate bootstrap` and
`scripts/deploy validate runtime` with Terraform installed. The ECS service
defaults to zero workers and requires an immutable image digest. Real AWS
provisioning and recovery validation require a separately approved run.
