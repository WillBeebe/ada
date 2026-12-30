# AGENTS.md — `ada`

Ada (`github.com/WillBeebe/ada`) is Catena's runnable Go Mater host combining **Projection** scopes (`mater/projection.View[I,O]`, pinned Memoria room watcher, and rebuildable `mater/memory` release readings), a durable **Obligation** host (`BudgetLedger.Snapshot/Restore`, direct `mater/effect.Recover` + optional `effect.ShadowRecorder`), Sui inspection (`self/`), Tatrix experiment supervision (`tatrix/`), and full 53-check `mater/contracttest` conformance. Root `ada` is headless core with zero `nectere/*` or `ada-conversation` dependencies; optional capabilities live in separate nested modules `conversation` (`AV`), `adapters/nectere` (`AN`), `adapters/self/operational/nectere` (`AO`), and `bundle` (`AF`), alongside `adapters/self/sharedstore/pgwirecas`. See `README.md`, `docs/profiles-and-migration.md`, and `MEMORY.md`.

## Language & Tooling Policy (Go + Fari Only — No New Python)

- **Zero new Python:** Never create new `.py` files or inline `python3` blocks in scripts, CI workflows, Makefiles, validation helpers, or tests.
- **Default to pure Go + Fari:** Keep host runtime, obligation store, projections, live Catena adapters, CLI (`cmd/ada`), and conformance tests in Go 1.27+ with `GOWORK=off GOPROXY=off`; express new decision policies in `.fari` where supported.

## Key Invariants

- **Real sibling stores, never fake clones:** `ada/adapters/eventum` must back onto real `eventum/reviewwatch.SQLiteStore` + `reviewwatch.Reconciler`; `ada/adapters/nectere` must back onto Nectere's real `nectere/v2/turnloopapi` (`OutboxStore` + `ReviewHost`). Never duplicate internal Nectere or Eventum schemas inside Ada.
- **Local-only execution:** Adapters and CLI modes use local temp/configured SQLite WAL stores, local `FileStore`, and authenticated loopback (`127.0.0.1`) HTTP endpoints only — never embed remote credentials or call external network endpoints.
- **Mater conformance & boundary safety:** Preserve all 53 `mater/contracttest` checks (`TestAdaMaterConformance53Checks`), `mater/projection.View[I,O]` delegation in `view.go`, `BudgetLedger.Snapshot/Restore` conservation in `store.go`, and direct `mater/effect.Recover` (without tautological host self-comparisons) in `obligation.go`.

## Build & Verification

Run from `ada/` (standalone core targets require **no** sibling checkouts or optional module directories; never commit `go.work` or `replace` directives):

```sh
GOWORK=off GOPROXY=off make verify          # alias of verify-core (vet, test-race, verify-pgwirecas)
GOWORK=off GOPROXY=off make conformance
GOWORK=off GOPROXY=off make build-core      # writes dist/core/ada
GOWORK=off GOPROXY=off make demo
GOWORK=off GOPROXY=off make wake

# Optional nested modules & cross-repo integration (uses disposable external go.work;
# pass NECTERE_DIR=../nectere for untagged local staging prior to P01/P02):
make build-profiles NECTERE_DIR=../nectere  # writes dist/{core,voice,bridge,full}/ada
make adapters NECTERE_DIR=../nectere
make verify-integrations NECTERE_DIR=../nectere
```
