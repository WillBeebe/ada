# AGENTS.md — `ada`

Ada (`github.com/WillBeebe/ada`, versioned on `main`, tagged `v0.2.0`) is Catena's runnable Go Mater host combining **Projection** scopes (`mater/projection.View[I,O]`, pinned Memoria room watcher, and rebuildable `mater/memory` release readings), a durable **Obligation** host (`BudgetLedger.Snapshot/Restore`, direct `mater/effect.Recover` + optional `effect.ShadowRecorder`), full 53-check `mater/contracttest` conformance, and live local adapters for **Eventum** (`eventum/reviewwatch`) and **Nectere** (`nectere/v2/turnloopapi`). See `README.md` and `MEMORY.md`.

## Language & Tooling Policy (Go + Fari Only — No New Python)

- **Zero new Python:** Never create new `.py` files or inline `python3` blocks in scripts, CI workflows, Makefiles, validation helpers, or tests.
- **Default to pure Go + Fari:** Keep host runtime, obligation store, projections, live Catena adapters, CLI (`cmd/ada`), and conformance tests in Go 1.26+ with `GOWORK=off GOPROXY=off`; express new decision policies in `.fari` where supported.

## Key Invariants

- **Real sibling stores, never fake clones:** `ada/adapters/eventum` must back onto real `eventum/reviewwatch.SQLiteStore` + `reviewwatch.Reconciler`; `ada/adapters/nectere` must back onto Nectere's real `nectere/v2/turnloopapi` (`OutboxStore` + `ReviewHost`). Never duplicate internal Nectere or Eventum schemas inside Ada.
- **Local-only execution:** Adapters and CLI modes use local temp/configured SQLite WAL stores, local `FileStore`, and authenticated loopback (`127.0.0.1`) HTTP endpoints only — never embed remote credentials or call external network endpoints.
- **Mater conformance & boundary safety:** Preserve all 53 `mater/contracttest` checks (`TestAdaMaterConformance53Checks`), `mater/projection.View[I,O]` delegation in `view.go`, `BudgetLedger.Snapshot/Restore` conservation in `store.go`, and direct `mater/effect.Recover` (without tautological host self-comparisons) in `obligation.go`.

## Build & Verification

Run from `ada/` (with sibling `../mater`, `../memoria`, `../eventum`, and `../nectere` checkouts present):

```sh
GOWORK=off GOPROXY=off make verify
GOWORK=off GOPROXY=off make conformance
GOWORK=off GOPROXY=off make adapters
GOWORK=off GOPROXY=off make demo
GOWORK=off GOPROXY=off make wake
```
