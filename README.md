# Ada · Catena's runnable Mater host (`v0.2.0`)

Catena Ada (`github.com/WillBeebe/ada`, versioned on `main` and tagged `v0.2.0`) runs directly on [Mater](../mater/README.md), [Memoria/mater](../memoria/mater/README.md), [Eventum](../eventum/README.md), and [Nectere](../nectere/README.md). It combines reusable **Projection** scopes (`mater/projection.View[I,O]`, pinned Memoria room watcher, and rebuildable `mater/memory` release readings), a pure-Go durable **Obligation** host (`BudgetLedger.Snapshot/Restore` + direct `mater/effect.Recover` and optional `effect.ShadowRecorder`), and **live local Catena adapters** for Eventum and Nectere backed by real SQLite WAL stores and authenticated loopback HTTP Watch & Repair Ports.

All modes run locally with optional on-disk state directories (`-state-dir`) and loopback `127.0.0.1` servers — no remote credentials or external network endpoints are required.

## Ada Tatrix · experiment supervisor

[Tatrix](tatrix/README.md) runs local experiment DAGs using the Ada obligation outbox and Fari 5, and connects to Nectere's durable every-job completion feed and managed `10% -> 100%` rollout lifecycle strictly over authenticated loopback HTTP (`adapters/tatrix`).

Preview the included offline example with `go -C ada run ./cmd/ada -mode=tatrix -graph tatrix/examples/ada07.json` (no studies launched, no state written). Full `-mode=tatrix` operations support either `-tatrix-op=<op>` or positional subcommands:

- `plan`: Validate a graph and emit a dry-run tree/ledger report (or initialize durable state when `-state-dir` is set).
- `run`: Execute offline trials (`-graph`, `-trial`, `-manifest`, `-state-dir`) with pinned artifacts and durable receipts.
- `status`: Rebuild the live tree, sortable value ledger (`-sort-by`, `-sort-desc`), and portfolio summary strictly from receipts.
- `why`: Reconstruct causal readiness, standing-authorization, and delegation explanations for `-node <id>`.
- `pause` / `resume`: Durably halt and resume campaign dispatch with `-reason`.
- `import-evidence`: Ingest structured `JobObservation` JSON telemetry (`-evidence <file.json>`) into incremental stats and advisor wakeups.
- `rollback`: Perform selective CAS rollback (`-target <pin-or-node>`) preserving independent sibling wins, or coordinated live Nectere + Tatrix rollback (`-nectere-url`, `-experiment-id`).
- `watch-jobs`: Stream Nectere's authenticated loopback every-job completion feed (`GET /api/telemetry/experiments/completions?since_seq=...`) with persistent replay cursor catch-up, strict `product`-only filtering (excluding `coding`, `eval`, and `doc` jobs), and optional `-reconcile-rollouts` / `-once` drain mode.

## Run locally

From the parent directory containing sibling `ada`, `mater`, `memoria`, `eventum`, and `nectere` checkouts, with Go 1.26+:

```sh
export GOWORK=off GOPROXY=off
go -C ada run ./cmd/ada -mode=demo
go -C ada run ./cmd/ada -mode=demo -receipt=false
go -C ada run ./cmd/ada -mode=wake
go -C ada run ./cmd/ada -mode=watch
go -C ada run ./cmd/ada -mode=conformance
go -C ada run ./cmd/ada -mode=eventum
go -C ada run ./cmd/ada -mode=nectere
go -C ada run ./cmd/ada -mode=adapters
make -C ada verify
```

Pass `-state-dir /tmp/ada-state` to persist `mater/memory.FileStore` generations, `DurableStore` obligation state, and live adapter SQLite WAL databases atomically on disk across restarts.

[go.mod](go.mod) pins published Catena modules (`ada-conversation v0.2.0`, `eventum v0.6.1`, `mater v1.0.1`, `memoria v0.3.1`, `memoria/mater v0.4.1`, `nectere/v2 v2.8.1`, `pgwire v0.1.1`, `vestigium v0.2.1`, `nexum/v3 v3.12.1`) with zero local replacements. Neither `mater` nor `memoria` imports Ada, and `mater v1.0.1` requires only `github.com/WillBeebe/pgwire v0.1.1`.

## Architecture

| Component | File(s) | Catena / Mater Integration |
| --- | --- | --- |
| Projection View | [view.go](view.go) | Thin wrapper delegating directly to `github.com/WillBeebe/mater/projection.View[I,O]` while preserving Ada's `View[T]` API (`Approve`, `ApproveSilent`, `Current`, `Published`). |
| Pinned Memoria Room | [room.go](room.go) | Directly wraps `github.com/WillBeebe/memoria/mater.Watcher` (`Projection` scope, Design-B pin-only discipline; never follows `<room>/current`; abstains on damaged pins or ties). |
| Rebuildable Local Memory | [memory_host.go](memory_host.go), [reading.go](reading.go) | Integrates `github.com/WillBeebe/mater/memory` (`Store` and atomic on-disk `FileStore`) for staged generations, first-wake synthesis (`NewReadingFromMemory`), instant revocation across engine and attached `View[Reading]` projections, and rollback preserving live ledger duties. |
| Durable Obligation Host | [obligation.go](obligation.go), [store.go](store.go) | Pure-Go durable `Obligation` host on `mater.NewWithOptions` with `RequestKey`/`RequestBinding`/`CheckRequestReplay`, atomic decision+cursor+outbox commit (`DecisionKey`, `OperationID`), `Fence`/`ValidateFence`, atomic `BudgetLedger.Snapshot()`/`Restore()` persistence & rollback, `CheckWitnessSeparation`, `WindowGate` finality, `PurposeProof`/`VerifyPurpose`, `CheckpointExtension`/`VerifyCheckpointRepair`, `ProfileManifest`/`NarrowGrant`, direct `mater/effect.Recover` crash reconciliation (plus optional `effect.ShadowRecorder` + external `HostClassifier`), and model-swap continuity. |
| Live Eventum Adapter | [adapters/eventum/eventum.go](adapters/eventum/eventum.go), [adapters/eventum/eventum_test.go](adapters/eventum/eventum_test.go) | Live `ada.Receiver` + read-only `mater/memory.PagedSource` backed by real WAL SQLite `eventum/reviewwatch.SQLiteStore`, `reviewwatch.Reconciler`, `reviewwatch.MapRepairLookupToMaterEffect`, and authenticated HTTP `ReviewPort`. |
| Live Nectere Adapter | [adapters/nectere/nectere.go](adapters/nectere/nectere.go), [adapters/nectere/nectere_test.go](adapters/nectere/nectere_test.go) | Live `ada.Receiver` + read-only `mater/memory.PagedSource` backed directly by Nectere's public `github.com/WillBeebe/nectere/v2/turnloopapi` (`OutboxStore` with Fari-validated `DecisionSnapshot`/`DecisionBatch`/`Action`/`ActionResult`, composite `(decision_id, action_id)` PK lookup, native `DecisionSettled` vocabulary, and real `ReviewHost` authenticated `/api/review-port/*` server). |
| Tatrix Nectere Loopback Bridge | [adapters/tatrix/client.go](adapters/tatrix/client.go), [adapters/tatrix/feed.go](adapters/tatrix/feed.go), [adapters/tatrix/ledger.go](adapters/tatrix/ledger.go), [adapters/tatrix/verify.go](adapters/tatrix/verify.go), [adapters/tatrix/handoff.go](adapters/tatrix/handoff.go) | Authenticated loopback-only HTTP client (`127.0.0.1` / `localhost` / `[::1]`) to Nectere's durable every-job completion feed (persistent replay cursor, strict `coding`/`eval`/`doc` exclusion) and managed `10% -> 100%` rollout coordinator (pre-launch GET reconciliation, staged `paused`/`0%` creation with exact stored-config & product-scope verification before activating `10%` and re-verifying, ownership-gated scoped evaluation, 5 independent stage receipts, and selective rollback/supersession) with zero `go.mod` replace directives. |
| Conformance Suite | [conformance_test.go](conformance_test.go), [view_test.go](view_test.go) | Executes all **53** `mater/contracttest` checks (`Compatibility` 3, `Recovery` R01–R20, `Projections` P01–P04, `Operations` O01–O12, `Memory` M01–M14 against both in-memory `Store` and atomic disk `FileStore` with reopen) plus crash-recovery, `BudgetLedger.Restore`, `ShadowRecorder`, revocation, and model-swap tests under `-race`. |
| CLI | [cmd/ada/main.go](cmd/ada/main.go), [cmd/ada/adapters.go](cmd/ada/adapters.go), [cmd/ada/tatrix.go](cmd/ada/tatrix.go), [cmd/ada/conversation.go](cmd/ada/conversation.go) | Supports `-mode=demo\|wake\|watch\|conformance\|eventum\|nectere\|adapters\|tatrix\|conversation`, Tatrix operations (`plan\|run\|status\|why\|pause\|resume\|import-evidence\|rollback\|watch-jobs`), `-receipt=true\|false`, and optional `-state-dir`. |

## Demo output (`-mode=demo`)

| Output line | Expected result | Why it matters |
| --- | --- | --- |
| 1 · local memory reading | Build `18`, `openDuty=review-1`, `acceptance=confirmed` (or `unknown` with `-receipt=false`), `review=unknown` | The build 17 → 18 correction changes the subject, not the open duty or review requirement. |
| 2 · pinned Memoria room, A | Counts `[0,0,12]`, prediction `"C"` | Only an explicitly approved SHA-256 snapshot pin is opened by `memoria/mater.Watcher`. |
| 3 · same room, B | Counts `[0,12,12]`, prediction `null` | A tie is explicit abstention (`null`). The previous favorite does not survive. |

See [MEMORY.md](MEMORY.md) for the local memory architecture and invariants.
