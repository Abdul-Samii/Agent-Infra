# Recovery results

The deterministic local matrix ran ten successful controls and thirty successful
process-kill trials per baseline. Five additional AgentInfra trials interrupted a
worker after the supported synthetic effect committed.

| Baseline | No-fault median, 10 runs | Reexecuted step positions, 30 faults | Repeated model attempts | Durable recovery P95 |
|---|---:|---:|---:|---:|
| Stateless restart | 0.456 s | 155 | 90 | Unavailable |
| Custom checkpoint-only | 0.495 s | 0 | 5 | 0.379 s |
| AgentInfra | 0.496 s | 0 | 5 | 0.801 s |

The P95 sample includes 25 pre-terminal fault trials per durable baseline. Five
post-terminal trials per durable baseline needed no resumed commit. Both durable
baselines repeated five model calls at the uncommitted-response boundary. Each of
the five effect trials recorded one committed receipt and returned the expected
report. These results cover a small synthetic workload with the mock provider.
The full runtime includes local queue visibility and lease waiting. The
checkpoint-only baseline depends on supervisor restart. No-fault timings include
worker startup and runtime overhead.

The [redacted evidence bundle](../experiments/evidence/local-recovery.json)
contains aggregate measurements generated from the private trial records.
[Reproduce and verify the matrix](../experiments/README.md) to generate fresh
observations for your machine.

## AWS sandbox validation

The Paris sandbox ran one successful mock smoke audit on ECS Fargate with
DynamoDB, SQS, and S3. In the first interruption drill, the 120-second run
deadline expired before the 330-second lease allowed takeover. The run failed
at cursor 1 with one committed effect.

A retry used a 600-second per-run deadline. ECS StopTask terminated the
instrumented worker after the effect committed. ECS recorded exit code 137.
A regular worker acquired fence 2, preserved the committed step, and completed
all 12 steps with one committed effect. Its S3 report matched the smoke
audit report. The first resumed commit was 83.6 seconds after ECS recorded the
original task as stopped, including the remaining lease wait.

These observations cover two interruption attempts on a synthetic fixture.
The AWS comparison matrix and live-model evaluation remain open. No paid
model calls ran. Billing was not checked. The sandbox was torn down and AWS
inventory checks confirmed there were no active project workers or managed
runtime resources.

## Runtime scope

Use `agentinfra timeline RUN_ID` to see the run checkpoint, ownership changes,
resume and failure observations, reserved model attempts, and committed effect
counts. Add `--json` for a bounded machine-readable view. A failure observation
records when the runtime detected a worker loss or lease loss. Exact kill times
come from fault-injection evidence. Repeated reservations count budget entries at
the same logical cursor. Live provider billing remains outside this prototype.

LangGraph persists graph state using thread-scoped checkpoints for resumption and
fault tolerance. Temporal uses workflow event history to replay durable workflow
execution. AgentInfra studies recovery of a bounded audit workload across
disposable workers with fenced commits and synthetic effect receipts. The
measured checkpoint baseline is custom. LangGraph and Temporal were outside the
benchmark. [LangGraph persistence](https://docs.langchain.com/oss/python/langgraph/persistence),
[Temporal workflow execution](https://docs.temporal.io/workflow-execution).
