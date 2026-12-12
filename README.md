# AgentInfra · Local prototype

Workers fail. Agents continue.

AgentInfra runs a bounded, tool-using Terraform fixture audit. After a worker
exits, a replacement can resume from saved steps, reuse supported effect
receipts, and retrieve the verified report.

```mermaid
flowchart LR
    Client["CLI / loopback API"] --> State["Run state, checkpoints, and receipts"]
    State --> Reconciler["Dispatch reconciliation"]
    Reconciler --> Queue["Job queue"]
    Queue --> Worker["Fenced worker"]
    Worker --> State
    Worker --> Artifacts["Content-addressed artifacts"]
    Worker --> Audit["Mock provider and allowlisted fixture tools"]
```

Local runs use SQLite and filesystem artifacts. The Compose integration uses
Boto3, the official AWS Emulator, and separate control, reconciliation, and
worker processes.

## Quickstart

Use Python 3.12 and uv.

```sh
uv sync --locked --python 3.12
make lint test demo-local

.venv/bin/agentinfra submit --fixture unsafe --request-id audit-1
.venv/bin/agentinfra worker --once
.venv/bin/agentinfra timeline RUN_ID
.venv/bin/agentinfra report RUN_ID
```

Replace `RUN_ID` with the ID from `submit`. Durable data defaults to `out/state`.
The unsafe fixture reports unrestricted SSH and disabled S3 public-access
protections. Both findings cite `main.tf.json`. The safe fixture has no findings.

## Measured recovery

All 125 local mock trials met their verification criteria. The stateless
baseline reexecuted 155 step positions. Both durable baselines preserved their
committed steps. All five AgentInfra effect-recovery trials committed exactly one
synthetic effect. AgentInfra’s local recovery P95 was 0.801 s across 25 trials
with a resumed commit, including queue and lease waiting. See the
[results and limitations](docs/recovery.md).

The Paris AWS sandbox also completed a mock smoke audit and recovered one
interrupted ECS audit with its committed checkpoint and single effect intact.
See the [sandbox observations](docs/recovery.md#aws-sandbox-validation).

## Scope and cleanup

This release candidate covers local execution, emulated AWS integration, and
a controlled AWS sandbox drill. Live-model behavior and production workloads
remain unverified. Receipt deduplication applies to the bundled synthetic effect. Local mock and emulator
checks incurred $0 in AWS and model request charges. Local machine costs were
unmeasured. Use `docker compose down` when finished with the emulator stack.
Stopping the emulator clears its in-memory resources.

- [Local operation and lifecycle controls](docs/operations.md)
- [Recovery methodology and comparison](docs/recovery.md)
- [Reproduce the evaluation](experiments/README.md)
- [Release review checklist](docs/release.md)
