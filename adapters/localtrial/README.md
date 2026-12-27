# `ada/adapters/localtrial` · Standalone Local Trial Adapter (`local_evaluator_v1`)

`localtrial` executes offline, deterministic, non-Ada, non-Nectere experiment campaigns on top of `ada/tatrix` using the generic `tatrix.Trial` callback and existing `tatrix.RunOptions`. It requires **zero** Nectere daemon, HTTP endpoint, credentials, or network access.

## Security & Routing Boundaries

- **Typed adapter routing (`ada/cmd/ada/tatrix.go`):** `routeTatrixTrial` selects `ada07_offline` (default) or `local_evaluator_v1` **before** both the graph-level and trial-level Ada 07 study ID regex checks (`offlineStudy`). Existing Ada 07 checks remain strictly enforced inside `ada07_offline`; unknown `-adapter` values fail closed.
- **Operator-installed evaluators only:** Evaluators are resolved strictly from `localtrial.Registry` by typed selector (`-evaluator local_queue_policy_v1`). Graph JSON nodes, workloads, and imported observation events cannot supply executable commands (`ErrUntrustedCommand` / `DisallowUnknownFields`).
- **Bound evaluator pin & fail-closed guards:** `localtrial.NewTrial` binds `adapter`, `evaluator_selector`, `evaluator_revision`, `workload_digest`, `control_policy`, `primary_metric`, `metric_direction`, `budget_millicents`, `timeout_ms`, and `candidate_policies` into the Tatrix `evaluatorPin`. Changing any bound input holds the campaign on restart or resume (`ada.ErrScopeMismatch`). Exceeding `budget_millicents` or `SharedSpendCeilingMillicents` holds the campaign (`ErrBudgetExceeded` / `tatrix.ErrUnauthorized`). Exceeding `-eval-timeout` aborts and holds the trial (`ErrEvalTimeout`).

## Sample Inputs (`tatrix/examples/`)

- Campaign DAG: [standalone_queue_campaign.json](../../tatrix/examples/standalone_queue_campaign.json) — 5-node non-Ada-07 DAG (`queue-policy.freeze`, `queue-slack-first`, `queue-slack-first.confirm`, `queue-batch-hedge`, `queue-batch-hedge.confirm`) with disjoint `overlap_group`s (`queue-ordering-slack` and `queue-ordering-batch`).
- Deterministic workload: [standalone_queue_workload.json](../../tatrix/examples/standalone_queue_workload.json) — `catena.standalone-queue-workload/v1` with disjoint `dev` (12 jobs) and `holdout` (12 jobs) integer-ms splits (`least_slack_first=0/12 (0 bps) < fifo=5/12 (4166 bps) < longest_job_first=8/12 (6666 bps)`).
- Evaluator binding config: [standalone_queue_evaluator.json](../../tatrix/examples/standalone_queue_evaluator.json) — binds `local_queue_policy_v1` (`v1`), `control_policy: "fifo"`, `primary_metric: "deadline_miss_rate_bps"`, `metric_direction: "minimize"`, `budget_millicents: 100`, `timeout_sec: 30`.

## CLI Invocation (Full Offline Lifecycle)

Run from `ada/` with `GOWORK=off GOPROXY=off`:

```sh
# 1. Dry-run plan (validates graph without creating state)
GOWORK=off GOPROXY=off go run ./cmd/ada -mode=tatrix plan \
  -adapter local_evaluator_v1 \
  -graph tatrix/examples/standalone_queue_campaign.json

# 2. Durable plan + run + automatic promotion of holdout-verified winners
GOWORK=off GOPROXY=off go run ./cmd/ada -mode=tatrix run \
  -adapter local_evaluator_v1 \
  -evaluator-config tatrix/examples/standalone_queue_evaluator.json \
  -graph tatrix/examples/standalone_queue_campaign.json \
  -state-dir /tmp/tatrix-standalone \
  -auto-adopt

# 3. Pause, import external evidence while paused, and resume
GOWORK=off GOPROXY=off go run ./cmd/ada -mode=tatrix pause \
  -state-dir /tmp/tatrix-standalone -reason "operator_review"
GOWORK=off GOPROXY=off go run ./cmd/ada -mode=tatrix import-evidence \
  -state-dir /tmp/tatrix-standalone -evidence /path/to/observations.json
GOWORK=off GOPROXY=off go run ./cmd/ada -mode=tatrix resume \
  -adapter local_evaluator_v1 \
  -evaluator-config tatrix/examples/standalone_queue_evaluator.json \
  -state-dir /tmp/tatrix-standalone -auto-adopt

# 4. Inspect status and causal node explanation
GOWORK=off GOPROXY=off go run ./cmd/ada -mode=tatrix status \
  -state-dir /tmp/tatrix-standalone -sort-by id
GOWORK=off GOPROXY=off go run ./cmd/ada -mode=tatrix why \
  -state-dir /tmp/tatrix-standalone -node queue-slack-first.confirm

# 5. Selective CAS rollback (marks only dependent descendants stale; preserves disjoint branches)
GOWORK=off GOPROXY=off go run ./cmd/ada -mode=tatrix rollback \
  -state-dir /tmp/tatrix-standalone -target queue-slack-first -reason "operator_revert"
```

## Expected Receipt (`localtrial.receipt/v1`)

Each trial execution writes a tamper-evident receipt at `<state-dir>/localtrial_receipts/<operation_id>.json` and sets `tatrix.Result.Evidence = "sha256:<receipt_digest>"` in `<state-dir>/<operation_id>.json`. Example observed holdout confirmation receipt for `queue-slack-first.confirm`:

```json
{
  "schema": "localtrial.receipt/v1",
  "adapter": "local_evaluator_v1",
  "operation_id": "34fd95f0f16e475360c2b01f6e418b18ae4c068a1edfa039e1b0e40f91ffecbb",
  "node_id": "queue-slack-first.confirm",
  "evaluator_selector": "local_queue_policy_v1",
  "evaluator_revision": "v1",
  "evaluator_pin": "b1b70bfe7a0035b75d2996ea173d88200f4ddbdbdb3da66a3697b0d8a00f36a5",
  "workload_digest": "5b166740cf2dd1a67a9601b29270e80830058f9a202a6c8da537769446aa2eb1",
  "split": "holdout",
  "control_policy": "fifo",
  "treatment_policy": "least_slack_first",
  "primary_metric": "deadline_miss_rate_bps",
  "metric_direction": "minimize",
  "budget_millicents": 100,
  "spend_millicents": 1,
  "timeout_ms": 30000,
  "decision": "advance",
  "candidate": "least_slack_first",
  "win_tier": 2,
  "holdout_verified": true,
  "interface_ok": true,
  "control_metrics": {
    "name": "deadline_miss_rate_bps",
    "mean": 4166,
    "unit": "bps",
    "samples": 12
  },
  "treatment_metrics": {
    "name": "deadline_miss_rate_bps",
    "mean": 0,
    "unit": "bps",
    "samples": 12
  },
  "rollback_ref": "restore-fifo-control",
  "reason": "least_slack_first improved deadline_miss_rate_bps (minimize): 0 vs control fifo 4166 on holdout split (12 jobs)",
  "details": {
    "control_bps": 4166,
    "control_misses": 5,
    "split": "holdout",
    "treatment_bps": 0,
    "treatment_misses": 0
  },
  "receipt_digest": "4aae231c671fddaacd3def9cc96538e5c2df1b70f24110a24086c527dd93fdc1"
}
```

## Offline Replay Commands

```sh
# A. Rebuild report, live_tree, value ledger, and portfolio strictly from durable receipts
rm -f /tmp/tatrix-standalone/report.json
GOWORK=off GOPROXY=off go run ./cmd/ada -mode=tatrix status \
  -state-dir /tmp/tatrix-standalone -sort-by id

# B. Idempotent replay against existing state (verifies evaluator pin; zero duplicate trial runs)
GOWORK=off GOPROXY=off go run ./cmd/ada -mode=tatrix run \
  -adapter local_evaluator_v1 \
  -evaluator-config tatrix/examples/standalone_queue_evaluator.json \
  -graph tatrix/examples/standalone_queue_campaign.json \
  -state-dir /tmp/tatrix-standalone -auto-adopt

# C. Clean-room byte-identical deterministic replay in a fresh state directory
GOWORK=off GOPROXY=off go run ./cmd/ada -mode=tatrix run \
  -adapter local_evaluator_v1 \
  -evaluator-config tatrix/examples/standalone_queue_evaluator.json \
  -graph tatrix/examples/standalone_queue_campaign.json \
  -state-dir /tmp/tatrix-standalone-replay -auto-adopt
```

## Adding a 2nd External Experiment (Zero Core Engine Edits)

`ada/tatrix` requires **no edits** to add additional external experiments:

1. **Declarative CLI experiment (reusing an installed evaluator):** Supply a new `-graph`, `-workload`, and CLI flags (`-evaluator local_queue_policy_v1 -control-policy earliest_deadline_first -primary-metric mean_flow_ms -metric-direction minimize -eval-budget 50 -eval-timeout 10s`).
2. **Custom evaluator implementation (`localtrial.Registry`):** Implement `localtrial.Evaluator` (`Selector()`, `Revision()`, `Evaluate(ctx, EvalRequest) (EvalOutput, error)`), register it via `reg.Register(myEval)`, and pass `localtrial.Config{Registry: reg, ...}` to `localtrial.NewTrial` + `tatrix.RunWithOptions`.
