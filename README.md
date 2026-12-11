# AgentInfra

Workers fail. Agents continue.

AgentInfra is an experimental execution platform for long-running tool-using agents.
M0 runs a bounded Terraform fixture audit locally with a deterministic mock provider.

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
Responses adapter is exercised with mocked HTTP. M0 keeps execution state in memory.
