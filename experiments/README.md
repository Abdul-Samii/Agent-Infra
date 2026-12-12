# Local recovery evaluation

From the repository root with the locked Python environment installed:

```sh
.venv/bin/python -m experiments.evaluate out/recovery-evaluation
.venv/bin/python -m experiments.evaluate out/recovery-evaluation --verify
```

Choose a new output directory for each run. The harness freezes the source,
fixture hashes, settings, seed, and schedule in a read-only manifest. It writes
trial and event JSONL, a recomputable summary, a report, cost notes, and cleanup
results. Add `--quick` for one run per cell to check the harness.

The comparison uses the same audit engine, read-only fixture mix, mock provider,
15 ms delay per model call, and run and call limits across three baselines:

| Baseline | Recovery |
|---|---|
| Stateless restart | Start over with volatile execution state. The supervisor carries forward the deadline and consumed call counts. |
| Custom checkpoint-only | Restart directly from durable SQLite checkpoints and artifacts. Uses a single supervised worker. |
| AgentInfra | Take over through the normal local queue and fenced lease. Keeps the durable store and artifacts. |

Each baseline has ten no-fault runs and five runs at each of six process-kill
boundaries. Five additional AgentInfra trials verify recovery after a supported
synthetic effect. All trial stores are fresh. The tests kill an isolated worker
at a barrier and launch its replacement. End-to-end time includes process
startup. AgentInfra recovery also includes queue visibility and lease expiry,
using short local test settings. The timings do not estimate ECS or model latency.

The verifier checks reports against fixture ground truth, compares stored steps
with the prefix observed at failure, and checks the authoritative effect counter
and receipt. P95 uses nearest rank and is descriptive for these sample sizes.
A durably completed run requires no resumed commit, and the stateless baseline
has no durable recovery latency. The experiment uses no cloud resources or
paid models. Local energy and compute costs are unmeasured.
