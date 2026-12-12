# Local operations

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

Run all commands from the repository root. Run `scripts/test-emulator` after the locked Python install to verify the SDK
operations and a worker kill in a separate Compose project. The emulator keeps
state in memory. Keep it running across worker replacement, and expect emulated
data to be lost on `docker compose down`. The package script checks the exact
x86-64 RPM checksum and accepts a local copy if the public release URL changes.

## AWS deployment definitions

The separate [ECR bootstrap](../infrastructure/bootstrap) and
[ECS runtime](../infrastructure/runtime) configurations can be formatted and
validated without an AWS account. Run `scripts/deploy validate bootstrap` and
`scripts/deploy validate runtime` with Terraform installed. The ECS service
defaults to zero workers and requires an immutable image digest. Real AWS
provisioning and recovery validation require a separately approved run.

## Run lifecycle and safety

Use `agentinfra pause RUN_ID`, `agentinfra resume RUN_ID --request-id RESUME_KEY`,
or `agentinfra cancel RUN_ID`. The loopback API exposes the same actions at
`POST /runs/{id}/pause`, `/resume`, and `/cancel`. Supply an `Idempotency-Key`
header for resume. Poll status to distinguish a requested stop from a committed one.

| Run state | Pause | Resume | Cancel |
|---|---|---|---|
| Queued | Pauses immediately | Conflict | Cancels immediately |
| Running | Stops at a safe boundary | Conflict | Stops at a safe boundary and overrides pending pause |
| Paused | Idempotent | Queues a new dispatch generation before the original deadline | Cancels immediately |
| Terminal | Conflict | Conflict for a new key | Idempotent if already canceled, otherwise conflict |

New accepted actions return HTTP 202. Repeated actions return 200 when idempotent.
A previously accepted resume key returns its original generation even after
the run moves on. Unknown runs return 404, invalid requests 422, and conflicting
transitions 409. An operation already in flight can finish before a stop takes
effect. Resume retains the checkpoint, deadline, and attempt reservations.

The durable worker uses a zero-cost mock provider. Optional
`AGENTINFRA_MAX_TOTAL_INPUT_UNITS` and `AGENTINFRA_MAX_TOTAL_OUTPUT_UNITS`
cap cumulative worst-case reservations. An ambiguous attempt still consumes
its reservation. These mock units provide no estimate of real provider charges.

Run `agentinfra reconcile --watch` for periodic dispatch and dead-letter repair.
Workers can recover deliveries already on the queue. An operator can explicitly
use `agentinfra replay-dlq RUN_ID` once per terminal dead-letter failure. This
queues an independent synthetic run with its own deadline and effect scope.
The original terminal record remains available for inspection.

Each worker handles one job. The managed Compose and ECS configurations cap the
pool at two workers. Lifecycle fields are additive to existing stored runs.
Workers reject unsupported checkpoint versions before starting new work.

