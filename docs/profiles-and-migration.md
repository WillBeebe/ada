# Ada CLI Profiles, Installation & API Migration

Ada separates its headless core module (`github.com/WillBeebe/ada`) from optional same-repository nested modules so the root module carries zero dependency on `github.com/WillBeebe/nectere/*` or `github.com/WillBeebe/ada-conversation` (in both production and test closures).

**These are not transparent patch-level changes.** Consumers and operators must explicitly adopt the new module boundaries, install paths, and import paths below following compatibility review prior to live cutover. The prior full package remains available until P03; no tag numbers, signing, or live cutover are preapproved in this document.

---

## 1. Module & Profile Map

| Key | Directory | Module Path | `cmd/ada` Flavor (`-h`) | Supported Modes / Role | Must Be Absent |
|---|---|---|---|---|---|
| `A` | `.` | `github.com/WillBeebe/ada` | `Build flavor: core` | `demo`, `wake`, `watch`, `conformance`, `self`, `tatrix` (incl. loopback supervision, offline replay, local trial); reusable `adapters/eventum` library | `ada-conversation`, `nectere/*`, `AV`, `AN`, `AO`, `AF`, `catena-labs` |
| `AV` | `conversation/` | `github.com/WillBeebe/ada/conversation` | `Build flavor: voice` | Core + `-mode=conversation` (all 19 `-conv-*` flags); preserves host import path; exports `conversation/cli.Hook()` | `nectere/*`, `AN`, `AO`, `AF` |
| `AN` | `adapters/nectere/` | `github.com/WillBeebe/ada/adapters/nectere` | `Build flavor: bridge` | Core + `-mode=eventum`, `nectere`, `adapters`; preserves receiver import path; exports `adapters/nectere/cli.Hook()` | `ada-conversation`, `AV`, `AO`, `AF`, direct `ada/self` |
| `AO` | `adapters/self/operational/nectere/` | `github.com/WillBeebe/ada/adapters/self/operational/nectere` | *(library only)* | Strictly read-only Sui observer for Nectere TurnLoop stores/snapshots; separated from `AN` to keep `ada/self` out of authorization paths | `ada-conversation`, `AV`, `AN`, `AF`, any write/mutation surface |
| `AF` | `bundle/` | `github.com/WillBeebe/ada/bundle` | `Build flavor: full` | Full compatibility CLI statically composing `A + AV + AN` (all 10 modes, all flags, errors, JSON, cancellation) | `init()`, process loaders, duplicate CLI code, direct `ada-conversation`/`nectere`/`AO` imports |
| — | `adapters/self/sharedstore/pgwirecas/` | `github.com/WillBeebe/ada/adapters/self/sharedstore/pgwirecas` | *(separate module)* | Shared-store CAS adapter (`pgwire`) | Unchanged isolation |

Why `-mode=eventum` lives in `AN`/`AF`: its live demonstration opens a real local Nectere `ReviewHost` over authenticated loopback HTTP. The reusable `github.com/WillBeebe/ada/adapters/eventum` library stays in root `A`.

---

## 2. Installing & Building Each Profile

Always install core and full binaries into **separate staging directories** so profiles never overwrite each other or a running binary. Verify the active flavor with `ada -h` (`Build flavor: <core|voice|bridge|full>`).

### A. Standalone `GOWORK=off` (after clean P01/P02 tags are published)

```sh
# Core (headless; no sibling repositories or optional directories required)
GOWORK=off GOBIN="$PWD/staging/core" go install github.com/WillBeebe/ada/cmd/ada@<clean-ada-tag>

# Voice-only (AV)
GOWORK=off GOBIN="$PWD/staging/voice" go install github.com/WillBeebe/ada/conversation/cmd/ada@<av-tag>

# Bridge-only (AN)
GOWORK=off GOBIN="$PWD/staging/bridge" go install github.com/WillBeebe/ada/adapters/nectere/cmd/ada@<an-tag>

# Full compatibility distribution (AF)
GOWORK=off GOBIN="$PWD/staging/full" go install github.com/WillBeebe/ada/bundle/cmd/ada@<af-tag>
```

From a local checkout after P02 pins are committed:

```sh
GOWORK=off go -C . build -mod=readonly -o dist/core/ada ./cmd/ada
GOWORK=off go -C conversation build -mod=readonly -o ../dist/voice/ada ./cmd/ada
GOWORK=off go -C adapters/nectere build -mod=readonly -o ../../dist/bridge/ada ./cmd/ada
GOWORK=off go -C bundle build -mod=readonly -o ../dist/full/ada ./cmd/ada
```

### B. Pre-release Local Staging (disposable external `go.work`, never committed)

Before P01/P02 publish clean `github.com/WillBeebe/ada` and `github.com/WillBeebe/nectere/v2` tags and commit standalone `go.sum` files in `AV`/`AN`/`AO`/`AF`, the optional modules declare released pins only and omit `replace` directives. Use the `Makefile` staging targets (which write a temporary external `go.work` and delete it on exit):

```sh
# Core (always standalone, no sibling repo required)
make build-core

# All 4 profiles into dist/{core,voice,bridge,full}/ada
make build-profiles NECTERE_DIR=../nectere
```

Pass `DIST_DIR=<dir>` to stage elsewhere. Optionally pass `ADA_CONVERSATION_DIR=../ada-conversation` only when explicitly probing an unreleased `ada-conversation` checkout; leaving it unset resolves the published pin declared in `conversation/go.mod`.

### C. Headless Missing-Capability Contract

Running `go run ./cmd/ada` in the repository root is deliberately headless (`Build flavor: core`). Requesting `-mode=conversation`, any `-conv-*` flag, `-mode=eventum`, `-mode=nectere`, or `-mode=adapters` without the matching profile exits `1` with empty stdout, `ada: unavailable: ...` install guidance on stderr, zero secret leakage, and zero state-directory writes.

---

## 3. Upgrade & Rollback (Separate Staging Directories)

1. Stop admission for the target scope and record the existing binary SHA-256, state-directory digests, active writer/epoch, and pending receipts.
2. Build or install the candidate profile into a **new** directory (never overwrite the prior binary in place), then switch an atomic symlink after verifying `ada -h` and `go version -m`.
3. Use separate state directories for passive comparisons — never attach two live writers to the same store.
4. No on-disk store schemas change in this split. To roll back, stop active runs/previews, flip the symlink back to the **entire** prior compatible binary set (not just one CLI), and verify the prior binary SHA-256 and `-mode=wake` / `-mode=conformance` outputs. Never retag a published version.

---

## 4. Public API Migration: `adapters/self/operational` → `AO`

Nectere-specific read-only Sui observer symbols moved out of root `github.com/WillBeebe/ada/adapters/self/operational` into `github.com/WillBeebe/ada/adapters/self/operational/nectere` (`AO`). No root compatibility alias importing `AO` is provided.

| Symbol | Old Import Path (`ada@v0.4.4`) | New Import Path (`AO`) | Notes |
|---|---|---|---|
| `NectereReader` | `github.com/WillBeebe/ada/adapters/self/operational` | `github.com/WillBeebe/ada/adapters/self/operational/nectere` | Unchanged 3 read-only methods (`LoadOutboxActions`, `LoadDecisions`, `LoadTurnObservations`) |
| `NectereSnapshot` | `github.com/WillBeebe/ada/adapters/self/operational` | `github.com/WillBeebe/ada/adapters/self/operational/nectere` | Unchanged struct fields |
| `NectereAdapter` | `github.com/WillBeebe/ada/adapters/self/operational` | `github.com/WillBeebe/ada/adapters/self/operational/nectere` | Unchanged; only exported method is `ReadSummary` |
| `NewNectereAdapter` | `github.com/WillBeebe/ada/adapters/self/operational` | `github.com/WillBeebe/ada/adapters/self/operational/nectere` | Unchanged signature |
| `NewNectereSnapshotAdapter` | `github.com/WillBeebe/ada/adapters/self/operational` | `github.com/WillBeebe/ada/adapters/self/operational/nectere` | Unchanged; clones all 3 input slices |
| `(*NectereAdapter).ReadSummary` | `github.com/WillBeebe/ada/adapters/self/operational` | `github.com/WillBeebe/ada/adapters/self/operational/nectere` | Unchanged signature and audience/error semantics |
| `MapNectereSummary` | `github.com/WillBeebe/ada/adapters/self/operational` | `github.com/WillBeebe/ada/adapters/self/operational/nectere` | Unchanged signature |

Remaining in `github.com/WillBeebe/ada/adapters/self/operational`: `EventumReader`, `EventumSnapshot`, `EventumAdapter`, `NewEventumAdapter`, `NewEventumSnapshotAdapter`, `MapEventumSummary`, `MemoryLedger*`, `Obligation*`, `DurableStoreReader`, `ObligationHostReader`.

```go
// Before:
import "github.com/WillBeebe/ada/adapters/self/operational"
// obs := operational.NewNectereAdapter(reader, swarmID)

// After (also require github.com/WillBeebe/ada/adapters/self/operational/nectere):
import nectereobs "github.com/WillBeebe/ada/adapters/self/operational/nectere"
// obs := nectereobs.NewNectereAdapter(reader, swarmID)
```

---

## 5. Upgrading Consumers of `AV` and `AN` (`ambiguous import` & SQLite Driver)

`github.com/WillBeebe/ada/conversation` (`AV`) and `github.com/WillBeebe/ada/adapters/nectere` (`AN`) preserve their Go package import paths. Because `github.com/WillBeebe/ada v0.4.4` and earlier contained both directories inside the root module, selecting `v0.4.4` alongside `AV` or `AN` fails with:

- `ambiguous import: found package github.com/WillBeebe/ada/conversation in multiple modules`
- `ambiguous import: found package github.com/WillBeebe/ada/adapters/nectere in multiple modules`

**Upgrade the root pin and nested modules together.** When upgrading a consumer from `ada@v0.4.4` to *multiple* `v0.1.0` nested modules in one command, include `github.com/WillBeebe/ada@v0.5.0` explicitly alongside them (omitting any nested module you do not import):

```sh
go get \
  github.com/WillBeebe/ada@v0.5.0 \
  github.com/WillBeebe/ada/conversation@v0.1.0 \
  github.com/WillBeebe/ada/adapters/nectere@v0.1.0 \
  github.com/WillBeebe/ada/adapters/self/operational/nectere@v0.1.0
```

- **Why the explicit root pin matters:** Omitting `github.com/WillBeebe/ada@v0.5.0` when passing multiple `v0.1.0` nested modules causes `go get` to try resolving `ada@v0.1.0` matching the nested tag and fail (`requires github.com/WillBeebe/ada@v0.5.0, not github.com/WillBeebe/ada@v0.1.0 (matching github.com/WillBeebe/ada/adapters/nectere@v0.1.0)`).
- **Single-module vs. hand-edited `go.mod`:** Running `go get github.com/WillBeebe/ada/conversation@v0.1.0` by itself auto-lifts `ada` from `v0.4.4` to `v0.5.0`, whereas hand-editing `go.mod` to add a nested module while leaving `ada v0.4.4` and running `go mod tidy` fails with `ambiguous import` under Go 1.27 lazy module graph pruning.

**SQLite driver registration:** The decoupled `github.com/WillBeebe/nectere/v2/turnloopapi` no longer pulls in Nectere's `internal/server`, so it no longer transitively registers `modernc.org/sqlite`. `AN` registers `_ "modernc.org/sqlite"` explicitly; `AO` production code stays driver-free because it accepts a `NectereReader`/`NectereSnapshot`. Any caller opening a real SQLite `*turnloopapi.OutboxStore` (including `AO` tests) must import `_ "modernc.org/sqlite"`.

---

## 6. Verification Targets & CI Workflows

- `make verify-core` (alias `make verify`): runs `vet`, `test-race` (no `-skip`; includes `tatrix.TestE2EDrill_ActivationBoundary`), and `verify-pgwirecas` (derives the temporary `go.work` `go` version dynamically from included `go.mod` minima). Requires no sibling repos or optional directories.
- `make verify-integrations NECTERE_DIR=../nectere`: staging workspace run of `AV`, `AN`, `AO`, `AF` plus the mandatory `//go:build integration` drill `tatrix.TestE2EDrill_CrossRepoContracts` (fails hard if sibling repos are missing or zero tests match). **Full repository qualification must run both `verify-core` and `verify-integrations`.**
- `make adapters NECTERE_DIR=../nectere`: executes AN's `./adapters/nectere/cmd/ada -mode=adapters` inside a disposable external `go.work`.
- `.github/workflows/test.yml` (`Test` aggregate): standalone `GOWORK=off` root `static`, `test-root`, `test-root-archive` (with `conversation/`, `adapters/nectere/`, `adapters/self/operational/nectere/`, `bundle/` deleted), and `test-pgwirecas`. Zero self-references to unpublished modules.
- `.github/workflows/nested-modules.yml` (`Nested Modules` aggregate): standalone `GOWORK=off` readonly CI for each individual nested module (`av-conversation`, `an-adapters-nectere`, `ao-operational-nectere`, `af-bundle`, `pgwirecas`). Both aggregates use `if: always()` and fail if any required job result is not strictly `success`.
