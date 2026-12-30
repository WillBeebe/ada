# Ada · Catena's runnable Mater host

Catena Ada (`github.com/WillBeebe/ada`) runs directly on [Mater](../mater/README.md), [Memoria/mater](../memoria/mater/README.md), and [Eventum](../eventum/README.md). It combines reusable **Projection** scopes (`mater/projection.View[I,O]`, pinned Memoria room watcher, and rebuildable `mater/memory` release readings), a pure-Go durable **Obligation** host (`BudgetLedger.Snapshot/Restore` + direct `mater/effect.Recover` and optional `effect.ShadowRecorder`), Sui inspection (`self/`), and [Tatrix](tatrix/README.md) autonomous experiment supervision.

The root module (`github.com/WillBeebe/ada`) is deliberately **headless core** with zero dependency on `github.com/WillBeebe/nectere/*` or `github.com/WillBeebe/ada-conversation` and builds without sibling repositories. Optional capabilities live in separate same-repository nested modules:

- `github.com/WillBeebe/ada/conversation` (`AV`): conversation host and voice-only CLI (`./conversation/cmd/ada`)
- `github.com/WillBeebe/ada/adapters/nectere` (`AN`): Nectere receiver and live A02 adapter-drill CLI (`./adapters/nectere/cmd/ada`)
- `github.com/WillBeebe/ada/adapters/self/operational/nectere` (`AO`): strictly read-only Sui observer for Nectere TurnLoop stores/snapshots
- `github.com/WillBeebe/ada/bundle` (`AF`): full compatibility CLI statically composing `A + AV + AN` (`./bundle/cmd/ada`)
- `github.com/WillBeebe/ada/adapters/self/sharedstore/pgwirecas`: isolated `pgwire` shared-store CAS module

See [docs/profiles-and-migration.md](docs/profiles-and-migration.md) for per-profile install instructions, separate-directory upgrade/rollback steps, the `adapters/self/operational` → `AO` API migration map, and `AV`/`AN` `ambiguous import` upgrade guidance.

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

Stock root commands require Go 1.27+ and **no** sibling checkouts or optional module directories (headless `Build flavor: core`; requesting `conversation`, `-conv-*`, `eventum`, `nectere`, or `adapters` exits `1` with install guidance and zero state-directory writes):

```sh
export GOWORK=off GOPROXY=off
go -C ada run ./cmd/ada -mode=demo
go -C ada run ./cmd/ada -mode=demo -receipt=false
go -C ada run ./cmd/ada -mode=wake
go -C ada run ./cmd/ada -mode=watch
go -C ada run ./cmd/ada -mode=conformance
make -C ada verify
```

Build all four CLI profiles into separate staging directories (`dist/{core,voice,bridge,full}/ada`) and run the paired live adapter drill or full integration lane (pre-P02 staging uses a disposable external `go.work`; pass `NECTERE_DIR=../nectere` when targeting an untagged local Nectere checkout):

```sh
make -C ada build-profiles NECTERE_DIR=../nectere
make -C ada adapters NECTERE_DIR=../nectere
make -C ada verify-integrations NECTERE_DIR=../nectere
```

Full repository qualification must run both `make verify-core` (aliased by `make verify`) and `make verify-integrations`. Pass `-state-dir ./ada-state` to persist `mater/memory.FileStore` generations, `DurableStore` obligation state, and live adapter SQLite WAL databases atomically on disk across restarts.

Root [go.mod](go.mod) pins published Catena modules (`eventum v0.6.3`, `mater v1.0.2`, `memoria v0.3.1`, `memoria/mater v0.4.2`, `pgwire v0.1.2`, `vestigium v0.2.2`, plus indirect `nexum/v3 v3.12.2` via `eventum/adapter/nectere`) with zero local `replace` directives and zero `nectere/*` or `ada-conversation` dependencies. Neither `mater` nor `memoria` imports Ada.

## Architecture

| Component | File(s) | Catena / Mater Integration |
| --- | --- | --- |
| Projection View | [view.go](view.go) | Thin wrapper delegating directly to `github.com/WillBeebe/mater/projection.View[I,O]` while preserving Ada's `View[T]` API (`Approve`, `ApproveSilent`, `Current`, `Published`). |
| Pinned Memoria Room | [room.go](room.go) | Directly wraps `github.com/WillBeebe/memoria/mater.Watcher` (`Projection` scope, Design-B pin-only discipline; never follows `<room>/current`; abstains on damaged pins or ties). |
| Rebuildable Local Memory | [memory_host.go](memory_host.go), [reading.go](reading.go) | Integrates `github.com/WillBeebe/mater/memory` (`Store` and atomic on-disk `FileStore`) for staged generations, first-wake synthesis (`NewReadingFromMemory`), instant revocation across engine and attached `View[Reading]` projections, and rollback preserving live ledger duties. |
| Durable Obligation Host | [obligation.go](obligation.go), [store.go](store.go) | Pure-Go durable `Obligation` host on `mater.NewWithOptions` with `RequestKey`/`RequestBinding`/`CheckRequestReplay`, atomic decision+cursor+outbox commit (`DecisionKey`, `OperationID`), `Fence`/`ValidateFence`, atomic `BudgetLedger.Snapshot()`/`Restore()` persistence & rollback, `CheckWitnessSeparation`, `WindowGate` finality, `PurposeProof`/`VerifyPurpose`, `CheckpointExtension`/`VerifyCheckpointRepair`, `ProfileManifest`/`NarrowGrant`, direct `mater/effect.Recover` crash reconciliation (plus optional `effect.ShadowRecorder` + external `HostClassifier`), and model-swap continuity. |
| Live Eventum Adapter | [adapters/eventum/eventum.go](adapters/eventum/eventum.go), [adapters/eventum/eventum_test.go](adapters/eventum/eventum_test.go) | Live `ada.Receiver` + read-only `mater/memory.PagedSource` backed by real WAL SQLite `eventum/reviewwatch.SQLiteStore`, `reviewwatch.Reconciler`, `reviewwatch.MapRepairLookupToMaterEffect`, and authenticated HTTP `ReviewPort`. |
| Live Nectere Adapter (`AN`) | [adapters/nectere/go.mod](adapters/nectere/go.mod), [adapters/nectere/nectere.go](adapters/nectere/nectere.go) | Optional nested module (`github.com/WillBeebe/ada/adapters/nectere`): live `ada.Receiver` + read-only `mater/memory.PagedSource` backed directly by Nectere's public `github.com/WillBeebe/nectere/v2/turnloopapi` (`OutboxStore`, composite `(decision_id, action_id)` PK lookup, native `DecisionSettled` vocabulary, and real `ReviewHost` authenticated `/api/review-port/*` server) plus the live A02 CLI (`adapters/nectere/cli`, `adapters/nectere/cmd/ada`). |
| Tatrix Nectere Loopback Bridge | [adapters/tatrix/client.go](adapters/tatrix/client.go), [adapters/tatrix/feed.go](adapters/tatrix/feed.go), [adapters/tatrix/ledger.go](adapters/tatrix/ledger.go), [adapters/tatrix/verify.go](adapters/tatrix/verify.go), [adapters/tatrix/handoff.go](adapters/tatrix/handoff.go) | Authenticated loopback-only HTTP client (`127.0.0.1` / `localhost` / `[::1]`) to Nectere's durable every-job completion feed (persistent replay cursor, strict `coding`/`eval`/`doc` exclusion) and managed `10% -> 100%` rollout coordinator (pre-launch GET reconciliation, staged `paused`/`0%` creation with exact stored-config & product-scope verification before activating `10%` and re-verifying, ownership-gated scoped evaluation, 5 independent stage receipts, and selective rollback/supersession) with zero `go.mod` replace directives. |
| Conformance Suite | [conformance_test.go](conformance_test.go), [view_test.go](view_test.go) | Executes all **53** `mater/contracttest` checks (`Compatibility` 3, `Recovery` R01–R20, `Projections` P01–P04, `Operations` O01–O12, `Memory` M01–M14 against both in-memory `Store` and atomic disk `FileStore` with reopen) plus crash-recovery, `BudgetLedger.Restore`, `ShadowRecorder`, revocation, and model-swap tests under `-race`. |
| CLI & Profiles | [internal/adacli](internal/adacli), [cmd/ada/main.go](cmd/ada/main.go), [conversation/cmd/ada/main.go](conversation/cmd/ada/main.go), [adapters/nectere/cmd/ada/main.go](adapters/nectere/cmd/ada/main.go), [bundle/cmd/ada/main.go](bundle/cmd/ada/main.go) | Root `cmd/ada` (`core`) provides `demo\|wake\|watch\|conformance\|tatrix\|self`; `conversation/cmd/ada` (`voice`) adds `conversation`; `adapters/nectere/cmd/ada` (`bridge`) adds `eventum\|nectere\|adapters`; `bundle/cmd/ada` (`full`) statically composes all 10 modes. Supports Tatrix operations (`plan\|run\|status\|why\|pause\|resume\|import-evidence\|rollback\|watch-jobs`), `-receipt=true\|false`, and optional `-state-dir`. |

## Demo output (`-mode=demo`)

| Output line | Expected result | Why it matters |
| --- | --- | --- |
| 1 · local memory reading | Build `18`, `openDuty=review-1`, `acceptance=confirmed` (or `unknown` with `-receipt=false`), `review=unknown` | The build 17 → 18 correction changes the subject, not the open duty or review requirement. |
| 2 · pinned Memoria room, A | Counts `[0,0,12]`, prediction `"C"` | Only an explicitly approved SHA-256 snapshot pin is opened by `memoria/mater.Watcher`. |
| 3 · same room, B | Counts `[0,12,12]`, prediction `null` | A tie is explicit abstention (`null`). The previous favorite does not survive. |

See [MEMORY.md](MEMORY.md) for the local memory architecture and invariants.
