# Ada Tatrix · Autonomous Experiment Supervisor

Ada Tatrix (a contraction of *Experimentatrix*) is a sibling of Custos, not a Custos feature. It supervises bounded, crash-recoverable experiment dependency graphs from `ada/tatrix` on top of Ada's durable obligation outbox (`ada`) and compiled Fari 5 standing-authorization policies (`ada/tatrix/internal/gate/gate.fari`). Ada 07 is its first example campaign, not a compile-time dependency of the controller.

> **Activation notice:** This documentation describes architecture, operator commands, and verification drills. Reading or updating it does not activate a live experiment or alter live traffic.

## Architecture & Ownership Boundaries

| Repository / Package | Owns | Does Not Own |
|---|---|---|
| `ada/tatrix` | Graph revisions, typed edge readiness, compiled Fari 5 standing authorization, shared spend/concurrency ceilings, every-job incremental statistics, coding-agent delegation verification, CAS candidate pinning, selective rollback, and receipt-rebuilt live tree / value ledger. | VM maintenance, traffic assignment, or a second rollout evaluator. |
| `ada/adapters/tatrix` | Authenticated loopback-only HTTP bridge (`127.0.0.1` / `localhost` / `[::1]`) to Nectere's durable every-job completion feed (persistent replay cursor, strict `product`-only filtering) and managed rollout lifecycle (two-phase `paused`/`0%` staging, read-back verification, five independent stage receipts, coordinated rollback/supersession). | Direct imports of Nectere internal packages or `ada/go.mod` `replace` directives. |
| `CogitamusAdvisor` | Reviewing affected-node telemetry and proposing `add`, `reprioritize`, `commission`, `replicate`, `combine`, `retire`, or `no_change` actions with deterministic `LocalFallbackAdvisor` fallback. | Approving its own proposals, mutating thresholds mid-test, or writing production flags. |
| `nectere` | Durable every-job completion feed (`GET /api/telemetry/experiments/completions`), gap retention on failed trial writes, runtime feature flags, sticky exposure, transactional evaluation, `10 -> 25 -> 50 -> 75 -> 100%` ramps, bake/graduation, bounded no-win expiry, rollback, and runtime epoch bumps. | Choosing the research agenda or inferring a scientific win from task completion. |
| `catena-labs/cogitamus/ada` | Versioned 25-node / 37-edge Ada 07 graph manifest (`cogitamus/ada/testdata/graph.json`), fixtures, `cmd/trial` CLI, `cmd/ada-panel` operator evaluation panel, strict paced replay, redaction, and verified pilot locks. | Long-lived inference, relay, or browser distribution. |
| `ada-conversation` | Reusable Go + Fari 5 runtime (`capture`, `f1`, `f2`, `turn`, `providers`, `controlkit`, `relay`), `cmd/ada-server`, `cmd/ada-relay`, and browser WASM audio client. Imports pinned dependencies; never imports the lab. | Lab datasets, scheduling, trial verdicts, or private reference assets. |

### Event-Driven Every-Job Progression (Zero Cron)

Tatrix evaluates after settled jobs, imported evidence, operator commands, or capacity changes. The controller itself does not run a cron loop or periodic graph scan; `FeedConsumer.Watch` (`watch-jobs`) is wake-driven via an event channel with a configurable fallback `-poll-interval` (default `2s`). When no runnable work exists, an idle graph performs zero trials, zero advisor calls, and zero journal writes.

```mermaid
flowchart TD
    Wake["Job settles, evidence arrives, or capacity returns"] --> Stats["StatsStore (dedup by terminal generation, cohort-isolated)"]
    Stats --> Adv["CogitamusAdvisor (affected nodes only; deterministic fallback)"]
    Adv --> Rev["ApplyRevisions (acyclic, depth/open-node caps, quarantine)"]
    Rev --> Gate["Fari 5 Gate (standing auth + typed edge readiness)"]
    Gate -->|Delegation node| Code["Isolated CodingAgent + DefaultDelegationVerifier (6 digest-bound hooks)"]
    Code -->|Verified| Run["Reserve budget & dispatch via Ada ObligationHost outbox"]
    Gate -->|Eligible| Run
    Gate -->|Waiting| Hold["Record missing parents / edge checks; continue unrelated branches"]
    Run --> Pin["Verify receipt & pin candidate in CASStore"]
    Pin -->|Offline contract| Next["Recheck direct children"]
    Pin -->|Production eligible| Nectere["adapters/tatrix: stage paused/0%, verify config, activate 10%"]
    Nectere -->|Win + bake| Grad["10->25->50->75->100% auto-graduate -> code_fold -> flag_cleanup"]
    Nectere -->|No win expiry| Exp["Return to control (0%) as inconclusive (not harm)"]
    Nectere -->|Harm / breach| RB["Rollback to 0% & mark only dependent children stale"]
    Grad --> Next
    RB --> Next
```

### Three Separate Decisions

1. **Execution validity:** Every trial commits `SlotPlanned` and spend reservation before dispatch, persists `<operation_id>.json` before settling `SlotApplied`, and binds its receipt digest (`tatrix.receipt/v1`). Tampered receipts, changed evaluator pins (`ada.ErrScopeMismatch`), stale CAS versions (`ErrCASConflict`), and late results referencing rolled-back pins (`ErrRollbackFailed`) are rejected fail-closed.
2. **Child readiness:** `CheckEdgeReady` evaluates `requires_win` (with optional `RequiredWinTier`), `interface_only`, and explicitly declared `SubstituteFallback` edges separately via the compiled Fari 5 gate. Unapproved substitutes are rejected. There is no whole-wave barrier: unrelated siblings run while proof-dependent children wait.
3. **Adoption & rollout:** `CASStore.AdoptCAS` rejects divergent sibling wins with `ErrCombinedTestRequired` until an explicit `combined` node verifies both pins together (no last-writer-wins). The frozen control pin remains anchored and untouched.

### Quarantine & Retired Treatments

Both `internal/gate/gate.fari` and `ada-conversation` permanently enforce two locked defaults that cannot be reopened by renaming or aliasing:

- **A3:** Adaptive endpoint threshold retest remains deferred; the fixed 560 ms endpoint is mandatory.
- **E4:** Online per-turn speculation learning remains retired and disabled.

Dynamically retired nodes are also recorded in `StandingAuthorization.QuarantinedTreatments` and `QuarantinedFingerprints` so equivalent treatments cannot be re-proposed under new IDs.

### Durable On-Disk State Layout

| File under `-state-dir` | Purpose |
|---|---|
| `tatrix_state.json` | Campaign metadata, scope/seed/evaluator pins, current graph revision, policy, observations, spend ledger, and `SettledPostProcessed` markers. |
| `obligation_state.json` | Durable Ada Obligation outbox store binding each node slot to its `OperationID`, committed `InputDigest`, and tamper-evident `ReceiptRef`. |
| `tatrix_journal.jsonl` | Append-only decision, advisor, revision, delegation, pin, rollback, pause, resume, and latency journal. |
| `<operation_id>.json` | Content-pinned trial receipts (retained permanently across rollbacks). |
| `cas/index.json`, `cas/<pin>.json` | Versioned CAS candidate staging index, anchored `ControlPin`, `ActivePins`, `StaleNodes`, and `RolledBackPins`. |
| `report.json` | Materialized latest report; fully rebuildable from receipts, CAS, stats, and journal via `status`. |
| `nectere_feed_cursor_<name>.json` | Durable completion-feed replay cursor (atomically updated **only after** `ImportEvidence` succeeds). |
| `nectere_rollout_ledger.json` | Durable managed rollout records, five independent stage receipts, and pre-staging `PendingLaunches`. |

---

## Operator Workflows (Without Reading Raw Logs)

Every core operational question is answered directly from structured `status` and `why` JSON output:

### 1. What ran?

```sh
GOWORK=off GOPROXY=off go -C ada run ./cmd/ada -mode=tatrix status -state-dir /tmp/tatrix-state -sort-by id
```

Inspect `entries[]` (`id`, `status`, `selection`, `operation`, `receipt`, `result.decision`, `spend_millicents`) and `portfolio.completed_node_count` / `portfolio.selected_node_count`.

### 2. What changed?

```sh
GOWORK=off GOPROXY=off go -C ada run ./cmd/ada -mode=tatrix status -state-dir /tmp/tatrix-state -sort-by net_realized -sort-desc
```

Inspect:
- `revision`: monotonically incremented on non-`no_change` graph mutations and rollbacks.
- `entries[].candidate_pin` and `live_tree[]`: active pin digests, `why_it_exists`, `status`, `stale`, and `rollback_status`.
- `ledger.rows[]`: sortable per-node `absolute_lift`, `relative_lift_pct`, `uncertainty_95`, `error_delta`, `tail_latency_delta_ms`, `impl_cost_usd`, `inference_cost_usd`, `eval_cost_usd`, `rollback_cost_usd`, `total_cost_usd`, `realized_impact_usd`, `projected_impact_usd`, `overlap_group`, and `roi`.
- `portfolio`: reports `realized_exposed_impact_usd` separately from `projected_full_adoption_impact_usd`, subtracts total cost, and deduplicates gains by `overlap_group` so overlapping wins are never double-counted.

Deleting `report.json` and re-running `status` regenerates the exact same `live_tree`, `ledger`, and `portfolio` from durable receipts, CAS pins, stats, and journal (and fails fail-closed if a settled `<operation_id>.json` receipt is missing). In a cold restore without `tatrix_state.json`, `report.json`, or `cas/`, replaying `tatrix_journal.jsonl` via `ApplyRevisions`, verifying `<operation_id>.json` digests and `InputDigest` against `obligation_state.json`, re-pinning via `CASStore.PinCandidateCAS`, and calling `RebuildLedgerAndTree` reconstructs the exact same dynamic graph, candidate pins, live tree, value ledger, and portfolio from the immutable seed definition.

### 3. Why did a child start or wait?

```sh
GOWORK=off GOPROXY=off go -C ada run ./cmd/ada -mode=tatrix why -state-dir /tmp/tatrix-state -node <node-id>
```

Inspect `edge_checks[]` (`parent_id`, `edge_kind`, `ready`, `reason`) as the authoritative per-edge Fari 5 gate verdict, alongside `summary`, `status`, `origin`, `creator`, `policy_rev`, `standing_auth`, `delegation_status`, `advisor_history[]`, and `stale_reason`. *(Note: when a parent settled as `interface_ok` or won below `RequiredWinTier`, `edge_checks[]` reports `waiting_on_<parent>` even if `entries[].missing` and the `summary` suffix omit it.)*

### 4. How do I undo it?

- **Local selective CAS rollback** (restores prior pin, keeps frozen control untouched, preserves historical receipts, marks only dependent downstream consumers `stale`):
  ```sh
  GOWORK=off GOPROXY=off go -C ada run ./cmd/ada -mode=tatrix rollback \
    -state-dir /tmp/tatrix-state -target <pin-digest-or-node-id> -reason "operator_revert"
  ```
- **Coordinated live Nectere + Tatrix rollback** (sets Nectere experiment to `0%` and `rolled_back`, then runs selective local CAS rollback):
  ```sh
  GOWORK=off GOPROXY=off go -C ada run ./cmd/ada -mode=tatrix rollback \
    -state-dir /tmp/tatrix-state -nectere-url http://127.0.0.1:<port> \
    -nectere-token "$ADA_NECTERE_TOKEN" -experiment-id <exp-id> -reason "guardrail_breach"
  ```
- **Halt and resume further dispatch:**
  ```sh
  GOWORK=off GOPROXY=off go -C ada run ./cmd/ada -mode=tatrix pause -state-dir /tmp/tatrix-state -reason "investigating"
  GOWORK=off GOPROXY=off go -C ada run ./cmd/ada -mode=tatrix resume -state-dir /tmp/tatrix-state -trial <trial-bin> -manifest <manifest.json>
  ```
- **Runtime server baseline rollback:** Restart `ada-server` with `--speculation=false` (the default), forcing arm `S0` with zero active experimental switches.

---

## CLI Command Reference

`ada -mode=tatrix` accepts either `-tatrix-op=<op>` or a positional subcommand (`ada -mode=tatrix <op> [flags]`):

| Operation | Purpose | Key Flags |
|---|---|---|
| *(none, no `-trial`)* | Legacy dry-run topological preview (writes nothing). | `-graph` |
| `plan` | Validate graph and emit dry-run tree/ledger (or initialize durable state when `-state-dir` is passed). | `-graph`, `[-state-dir]`, `[-evaluator-pin]`, `[-sort-by]`, `[-sort-desc]` |
| `run` | Execute pinned offline studies (`F1`, `F2`, `07-offline`, `[A-E][1-4]`) with Ada 07 (`-runner=ada07`) or Track-2 pure-Go replays (`-runner=nectere-offline` + `-replay-manifest`). | `-graph`, `-state-dir`, `[-runner ada07|nectere-offline]`, `[-trial]`, `[-manifest]`, `[-replay-manifest]`, `[-max-concurrency]`, `[-sort-by]`, `[-sort-desc]` |
| `status` | Rebuild `live_tree`, `ledger`, and `portfolio` strictly from durable state and receipts. | `-state-dir`, `[-sort-by]`, `[-sort-desc]` |
| `why` | Reconstruct causal readiness, standing-auth, delegation, and advisor explanation for one node. | `-state-dir`, `-node` |
| `pause` | Durably mark campaign paused so no new trials dispatch. | `-state-dir`, `[-reason]` |
| `resume` | Clear paused state, reconcile interrupted slots, and finish remaining eligible nodes (`ada07` or `nectere-offline`). | `-state-dir`, `[-runner]`, `[-trial]`, `[-manifest]`, `[-replay-manifest]`, `[-max-concurrency]` |
| `import-evidence` | Ingest `JobObservation` JSON (array, object, or `{"observations":[...]}`) into stats and advisor wakeups. | `-state-dir`, `-evidence` |
| `rollback` | Selective local CAS rollback or coordinated live Nectere + Tatrix rollback. | `-state-dir`, `-target` (or `-nectere-url` + `-experiment-id`), `[-reason]` |
| `watch-jobs` | Drain/watch Nectere's authenticated loopback completion feed with persistent cursor and optional rollout reconciliation/application. | `-state-dir`, `-nectere-url`, `-nectere-token` (or `ADA_NECTERE_TOKEN` / `NECTERE_TOKEN`), `[-source-kind]` (default `product`), `[-apply-rollouts]`, `[-soak-sec]`, `[-cursor-name]`, `[-experiment-id]`, `[-default-node]`, `[-exp-node-map]`, `[-page-limit]`, `[-poll-interval]`, `[-once]`, `[-reconcile-rollouts]` |
| `nectere-init` | Seed `portfolio.json` from an atlas ZIP/directory, plan wave-1 shards (`allow_production=false`), and write initial `atlas-live.json` with zero Nectere network calls. | `-state-dir`, `-seed-atlas`, `[-bindings]`, `[-source-kind coding]`, `[-spend-cap-usd 50]`, `[-max-live 2]`, `[-max-active-shards 2]` |
| `nectere-tick` | Run one (or `-once=false` continuous) autonomous supervision tick: feed drain, soak-gated rollout reconciliation, `NectereEvolutionAdvisor`, bounded `live_flag` launch (at most 1/24h when `-apply-rollouts`), `atlas-live.json` export. | `-state-dir`, `-nectere-url`, `-nectere-token`, `[-source-kind coding]`, `[-apply-rollouts=false]`, `[-soak-sec 86400]`, `[-once=true]`, `[-exp-node-map]`, `[-poll-interval]` |

### Companion Cross-Repo Commands

- **Lab graph & study runner (`catena-labs`):**
  ```sh
  GOWORK=off GOPROXY=off go -C catena-labs run ./cogitamus/ada/cmd/trial plan --format table|mermaid|json
  GOWORK=off GOPROXY=off go -C catena-labs run ./cogitamus/ada/cmd/trial why --node <id> --format text|json
  ```
- **Operator evaluation panel (`catena-labs`):**
  ```sh
  GOWORK=off GOPROXY=off go -C catena-labs run ./cogitamus/ada/cmd/ada-panel validate-clips
  GOWORK=off GOPROXY=off go -C catena-labs run ./cogitamus/ada/cmd/ada-panel listen-panel
  GOWORK=off GOPROXY=off go -C catena-labs run ./cogitamus/ada/cmd/ada-panel browser-import
  ```
- **Conversation runtime server & relay (`ada-conversation`):**
  ```sh
  GOWORK=off GOPROXY=off go -C ada-conversation run ./cmd/ada-server \
    --listen 127.0.0.1:8090 --bearer-token "$ADA_BEARER_TOKEN" \
    --asr-endpoint http://127.0.0.1:8081 --llm-endpoint http://127.0.0.1:8082
  GOWORK=off GOPROXY=off go -C ada-conversation run ./cmd/ada-relay \
    --listen 127.0.0.1:8091 --upstream http://127.0.0.1:8090 --upstream-bearer-token "$ADA_BEARER_TOKEN" --ui
  ```
  (`--live=true` is the default and fails closed without configured ASR/LLM endpoints; never falls back to fake inference.)

---

## Standing Authorization Model

- **Automatic inheritance without approval queues:** Every campaign created by `user` or `tatrix`—including dynamically generated children and follow-ups resumed after a restart—inherits standing authorization automatically. `origin`, `creator`, and `policy_rev` are mandatory and recorded for audit, not as an approval request.
- **Shared, non-escalatable limits:** Children and new Tatrix-proposed nodes cannot reset or raise `SharedSpendCeilingMillicents`, `SharedConcurrencyCeiling`, `MaxTotalBudgetSlots`, `MaxOpenNodes`, or topology-derived `MaxDepth`.
- **Nectere managed vs. unrelated defaults:**
  - Tatrix-managed experiments (`managed_by="tatrix"`) explicitly store `require_approval_for_graduate=false` and `allowed_source_kind="product"`, enabling zero-prompt graduation after the `10 -> 25 -> 50 -> 75 -> 100%` ramp and bake.
  - Unrelated Nectere experiments preserve the unchanged global default `require_approval_for_graduate=true` and pause in `awaiting_graduation_approval` after bake.
  - `RolloutCoordinator.ReconcileExperiment` refuses `triggerEval=true` on any experiment not owned by the local rollout ledger (`ErrExperimentUnowned`).
- **Bounded no-win expiry:** When `MaxTrials`, `MaxCostUSD`, or `MaxDurationSec` expires without a win, Nectere returns traffic to `0%` control classified as `inconclusive` (`StageInconclusive` receipt, `returned_to_control`), distinct from `harm` rollback.

---

## Shadow-to-Live Activation Boundary

`DefaultStandingAuthorization` starts with `AllowProduction: false`. Before any candidate exposes live traffic, all of the following gates are enforced fail-closed:

1. **Shadow / staged verification before activation:** `LaunchExperiment` reconciles via `GET`, persists `PendingLaunchIntent` with all immutable identity fields, stages the experiment `paused` at `0%` (zero exposure), reads it back via `GET`, and runs `VerifyStoredConfig` before calling `POST /pct` (`10`) and `POST /state` (`running`), then re-verifies via `GET` before recording `StageRegistration`.
2. **Registered default-off flag & control smoke test:** `FlagKey` must be non-empty, `ControlDefaultOff` and `SmokeTested` must be `true`, and stored `flag_key` / `layer` / `layer_mode` / `primary_metric` must match exactly.
3. **Trusted telemetry source & gap gating:** `Client` allows only loopback URLs (`127.0.0.1`, `localhost`, `[::1]`) with no embedded credentials, disallows redirects, and requires a non-empty bearer/sidecar token. Stored `allowed_source_kind` must equal `"product"`. Non-zero `open_gaps` hold promotion and block `traffic_ramp` / `bake_graduation` confirmation.
4. **Target permissions & data consent:** Fari 5 gate requires the resolved target flag (`AllowOffline`, `AllowCanary`, `AllowProduction`, `AllowRollback`) and `DataPermitted: true`.
5. **Explicit concurrency & spend ceilings:** `SharedSpendCeilingMillicents`, `SharedConcurrencyCeiling`, `MaxTrials`, `MaxCostUSD`, `MaxDurationSec`, and `RampSteps` are verified fail-closed.
6. **Verified rollback:** Every node requires `RollbackPath` or `Fallback`; every `LaunchRequest` requires a non-empty `RollbackRef`.
7. **Five separate lifecycle receipts:** `registration`, `traffic_ramp`, `bake_graduation`, `code_fold` (with runtime epoch bump), and `flag_cleanup` are confirmed independently and strictly in order (`ErrStagePrerequisiteMissing` otherwise); no single receipt proves all five.
8. **Privacy, consent & cohort isolation:**
   - The browser handshake (`ada-conversation/browser`) starts idle with zero pre-click capture and `ContinuousMode: false`, `ContinuousConsent: false`—no automatic microphone collection or consent bypass.
   - Offline speech fixtures (`eval`, `dev`, `doc` cohorts) are never equated with production-job outcomes (`ProdExposedCount` and `RealizedImpactUSD` count only exposed `prod` jobs), and `FeedConsumer` drops `coding`/`eval`/`doc` completion events even if a server ignores `source_kind`.
   - `HoldoutSplit` observations are tracked separately and excluded from tuning estimators.
   - Zero raw user content is persisted in the completion feed or `JobObservation` records.

---

## Verification & Acceptance Drills

Run the full module verification, 53 Mater conformance checks, and Phase 4 E2E acceptance drills from the workspace parent directory containing sibling `ada`, `ada-conversation`, `catena-labs`, and `nectere` checkouts:

```sh
GOWORK=off GOPROXY=off make -C ada verify
GOWORK=off GOPROXY=off make -C ada conformance
GOWORK=off GOPROXY=off go -C ada test -race -count=1 -v -run TestE2EDrill ./tatrix
```

### E2E Drill Coverage (`e2e_drills_test.go`)

| Test Suite | Covered Phase 4 Acceptance Drills |
|---|---|
| `TestE2EDrill_FeedOrdinaryDuplicateFailedTelemetryAndRestart` | Ordinary completions, defensive `product`-only filtering, duplicate/stale/superseding terminal generations, non-monotonic replay guard, failed telemetry write cursor safety, wake-driven `Watch` (zero sleep/polling), `open_gaps`, and crash recovery across all four durable boundaries (`AfterCommitBeforeMetaSave`, `BeforeSend`, `AfterReceipt`, `AfterCandidatePin`). |
| `TestE2EDrill_GraphAdditionIsolationDelegationReadinessAndFallback` | Automatic `ActionAdd`, `ActionNoChange`, duplicate rejection, A3/E4 no-reopen-by-rename quarantine, isolated coding-agent generation + `DefaultDelegationVerifier` (6 negative fail-closed cases + passing patch pin & trial), every eligible child launch, declared safe substitute, `interface_only` vs `requires_win` tier blocking, and unapproved substitute rejection. |
| `TestE2EDrill_RolloutRampBakeRollbackExpiryAndGlobalDefaults` | Two-phase `paused`/`0%` staging trace, ambiguous post-commit retry idempotency, `open_gaps` gating, winning `10 -> 25 -> 50 -> 75 -> 100%` ramp + bake + zero-prompt auto-graduation, five independent receipts (plus out-of-order rejection), `10%` rollback with selective child invalidation, bounded inconclusive expiry, and unchanged global `require_approval_for_graduate=true` default for unrelated Nectere experiments. |
| `TestE2EDrill_CombinedChangeStaleReceiptBudgetAndCampaignOrigins` | Conflicting sibling wins & failed combined change (no last-writer-wins), overlap-group deduplication, passing combined adoption, stale receipt/CAS/late-input/evaluator-pin rejection, exhausted shared budget conservation, `user`- and `tatrix`-created campaigns, dynamically generated follow-up after restart, idle-graph zero work, cold tree/ledger/pin/graph regeneration in a fresh directory from receipts/outbox/journal + immutable seed (plus missing/tampered follow-up receipt failures), and byte-identical second offline runs. |
| `TestE2EDrill_ActivationBoundaryAndCrossRepoContracts` | Shadow dry-run (`Apply: false`), staged config verification failure with zero traffic activation, loopback/token/target/data/rollback/flag/smoke-test checks, offline-vs-production cohort & holdout isolation, real `ada-conversation` (`cmd/ada-server` live fail-closed, A3/E4 lock, `S0` `/health`, turn/browser consent & rollback tests), real `catena-labs` (`cmd/trial` 25-node/37-edge graph + `cmd/ada` CLI run/determinism/`why`/`watch-jobs` + immutable `manifest.json`), and real `nectere` durable feed / expiry / global-default tests. |

## Autonomous Nectere Controller & 24h Dry-Run-First Workflow

Ada Tatrix supervises Nectere experiments using explicit source-kind isolation, 24h soak/cooldown cadence guards, and atomic living-atlas exports (`nectere-atlas-live/v1`).

1. **Seed offline (zero network calls):**
   ```sh
   GOWORK=off GOPROXY=off go -C ada run ./cmd/ada -mode=tatrix nectere-init \
     -state-dir /tmp/tatrix-nectere \
     -seed-atlas /path/to/atlas-seed.zip \
     -source-kind coding -max-live 2 -max-active-shards 2
   ```
   This creates `portfolio.json`, plans wave-1 shard(s) under `shards/` with `allow_production=false`, and writes initial `atlas-live.json` (`mode="dry_run"`). By default `-spend-cap-usd=0` decouples the synthetic `CostUSD` cap for in-Nectere feature-flag runs (leaving `MaxCostUSD=0` on Nectere so `MaxTrials=200`, `MaxDurationSec=7d`, `WTU`, and live quota buckets govern execution; pass `-spend-cap-usd <N>` with `N > 0` to enforce an explicit USD ceiling).

2. **Observe for at least 24h in dry-run mode (zero POST mutations):**
   ```sh
   GOWORK=off GOPROXY=off go -C ada run ./cmd/ada -mode=tatrix nectere-tick \
     -state-dir /tmp/tatrix-nectere -nectere-url http://127.0.0.1:PORT -nectere-token "$TOKEN"
   ```
   Defaults: `-source-kind=coding` (always rejecting `tatrix_self`, `eval`, `doc` fail-closed), `-apply-rollouts=false`, `-soak-sec=86400`, `-once=true`. Drains completions, deterministically verifies any waiting `<campaign>.freeze` protocol root offline as `interface_ok` once the runtime epoch is positive and `open_gaps == 0`, reconciles active rollouts read-only, inspects `ListExperiments` for `current_epoch` and observational statuses, runs `NectereEvolutionAdvisor`, and refreshes `atlas-live.json` (`mode="dry_run"`) without sending any HTTP `POST` mutations.

3. **Enable autonomous rollout transitions (`-apply-rollouts`):**
   ```sh
   GOWORK=off GOPROXY=off go -C ada run ./cmd/ada -mode=tatrix nectere-tick \
     -state-dir /tmp/tatrix-nectere -nectere-url http://127.0.0.1:PORT -nectere-token "$TOKEN" \
     -apply-rollouts
   ```
   When `-apply-rollouts=true`:
   - Launches **at most 1** ready enabled `live_flag` node per 24h (`CanLaunchLive`) respecting `-max-live` and exclusive-layer locks.
   - Stages each launch `paused` at `0%`, verifies stored config via `GET`, steps to `10%` `running` (`10 -> 25 -> 50 -> 100%`, `CooldownSec=86400`, `BakeHours=24`, `MinSoakSec=86400`, `AllowedSourceKind=coding`).
   - Holds non-hard-breach evaluations (`EvaluateExperiments`) until the `86400s` soak window clears; hard safety breaches keep instant rollback.
   - `watch-jobs` defaults remain 100% unchanged for Ada 07 (`-source-kind` empty -> `product`, `-apply-rollouts=false`).

4. **Track-2 pure-Go offline replays (`-runner=nectere-offline`):**
   ```sh
   GOWORK=off GOPROXY=off go -C ada run ./cmd/ada -mode=tatrix run \
     -runner nectere-offline -replay-manifest /path/to/replays.json \
     -graph /path/to/replay-graph.json -state-dir /tmp/tatrix-offline
   ```
   Executes SHA-256-pinned offline Nectere replay binaries (`consilium`, `inline-inquiry`, `critic`, `context`) via `offline_nectere.go` while leaving Ada 07's strict `offlineStudy` allowlist untouched.

## Nectere verification pilot — read-only assessment

`ada -mode=tatrix assess-nectere -node exp-dual-google-verify-std -evidence "$STATUS" -evidence-sha256 "$APPROVED_SHA256"` previews a pinned Nectere assessment. Repeat separately with `exp-free-flash-precheck` and its own evidence and digest. Use the **raw** JSON response from the authenticated Nectere `GET /api/telemetry/experiments/{id}` approved at freeze time (maximum 4 MiB), not a page of completions or a reduced client serialization. Preserve it privately outside the checkout. Supply its lowercase SHA-256 from an independently approved inventory. A digest binds bytes, not source authenticity or freshness. Validate the actual registry, schedule, cohort eligibility, data rights and sampling protocol before interpreting the output.

[NewVerificationTrial](../adapters/tatrix/pilot.go) returns an evaluator pin and a `tatrix.Trial` for one offline primary. The [Fari policy](../adapters/tatrix/internal/pilot/pilot.fari) maps Nectere's own assessment into `blocked`, `retire`, `inconclusive`, or at most tier-1 `advance`. It never applies an evaluation or calls the network. The CLI does not open campaign state. Rerunning a frozen preview is not fresh evidence. The ordinary `run` and `resume` still select the Ada 07 runner.

The pilot requires consistent epoch, update, stage, assignment-based sample-ratio checks, complete linked arms, valid WTU metrics, no telemetry gaps, positive Nectere ramp/bake advice and lower mean WTU with a two-study Bonferroni screen. Aggregate stats can span previous stages: if counts do not match cleanly, block rather than treating them as fresh evidence. Even exact counts cannot prove unit-level provenance, disjointness or joint exposure balance. Before commissioning a holdout, independently verify product-only rows by assigned unit, terminal generation, original stage and other flag arm. A new holdout evaluator is required for tier 2. No automatic graduation, code change, or flag cleanup follows from this pilot.
