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
verified when read. If a worker is killed, run `worker --once` again against the
same directory. The worker resumes from the committed cursor, and an interrupted
model attempt still counts against its budget. `reconcile` returns interrupted
runs to the local pending state for inspection or later pickup.

The local store supports one worker at a time on a POSIX filesystem. Recovery
tests kill the worker at commit boundaries and verify the completed report and
a single committed synthetic effect. The durable worker uses the mock provider.
