# Ada memory · a reading, not an authority

**Implemented on `github.com/WillBeebe/mater/memory`:** Catena Ada now runs directly on Mater's pure-stdlib, identity-bound, rebuildable local memory engine (`Store` in memory and crash-safe atomic `FileStore` on disk) via [memory_host.go](memory_host.go) and [reading.go](reading.go), verified against all 14 memory conformance invariants (`M01`–`M14`) in [conformance_test.go](conformance_test.go).

## Separate three questions

| Question | Source | Cannot establish |
| --- | --- | --- |
| What happened, who said it, and what changed? | `mater/memory` attributed, rebuildable generations (`Evidence`, `Episode`, `Correction`, `Relationship`) | Current authority, a new task, contact grants (`Relationship.GrantsAuthority() == false`), or the truth of a quote |
| What is still owed or already in flight? | Current authoritative `memory.Ledger` (`Duty`, holds, verified `Receipt`) and durable `ObligationHost` outbox ([obligation.go](obligation.go), [store.go](store.go)) | Permission to resend or evidence of completion from delivery alone |
| What might be useful next? | Isolated `memory.AdvisoryForecast` (`Observed == false`, `Promotable == false`) or `memoria/mater.Watcher` pinned room projections ([room.go](room.go)) | New observed evidence, access, standing, or training feedback into observed history |

An Ada invocation can be replaced (including swapping models between restarts) without moving identity. `MemoryHost` binds a stable `(tenant, subject)` identity to an approved `memory.SourceManifest` and dedicated store root.

## Implemented rebuild and lifecycle invariants (M01–M14)

1. **Identity & manifest binding (`M01`):** `NewMemoryHost` / `OpenMemoryHost` lock `(tenant, subject)` (including `identity.json` and symlink rejection on disk) and reject mismatched manifests.
2. **Fail-closed missing or inaccessible sources (`M02`):** Missing required sources (`ErrMissingRequiredSource`) and unreadable sources (`ErrSourceInaccessible`) fail closed and never auto-activate an incomplete generation.
3. **Cross-placement conflict blocking (`M03`):** Conflicting bodies across placements block auto-activation (`ErrGenerationConflict`) regardless of wall-clock timestamps.
4. **Deterministic paged import & exact accounting (`M04`):** Bounded `PagedSource` scans (`>500` rows) classify every candidate once (`Indexed + Excluded + Duplicates + Quarantined == Total`) and yield an identical `LogicalDigest` on rebuild across page sizes.
5. **Late-closure catch-up (`M05`):** Incremental rebuilds revisit open rows below `HighWaterSeq` so late closures update episodes accurately.
6. **Local precedence over lossy exports (`M06`):** Authoritative primary records outrank lossy `RoleExport` copies without false conflicts or data loss.
7. **Attribution & fixture filtering (`M07`):** Preserves `AttributionSelf`, `AttributionPeer`, `AttributionSharedDoc`, and `AttributionSystem`, excludes fixtures/credentials, and guarantees `Relationship.GrantsAuthority() == false`.
8. **Audience isolation (`M08`):** `QueryEvidence`, `QueryEpisodes`, `QueryRelationships`, and `FirstWake` isolate strictly by `(Tenant, Subject, Principal, Conversation, Purpose, Task)` and verified `Pin`.
9. **First-wake synthesis & budget protection (`M09`–`M10`):** `NewReadingFromMemory` joins the linear correction chain (e.g., build 17 → 18) with live `Ledger` duties and verified receipts; optional fields may truncate under `MaxBytes`, while mandatory vetoes, corrections, and open duties fail closed with `ErrBudgetExceeded` rather than being clipped.
10. **Instant revocation before refresh (`M11`):** `MemoryHost.Revoke` immediately suppresses matching excerpts and cached `DerivedSummary` entries inside `memory.Engine` (persisted atomically on `FileStore`) and synchronously calls `Approve("")` on all attached Mater `View[Reading]` projections.
11. **Advisory forecast isolation (`M12`):** `RecordForecast` rejects `Observed: true` or `Promotable: true` (`ErrInvalidForecast`) and never mixes forecasts into observed evidence.
12. **Atomic staged switch, rollback & race safety (`M13`–`M14`):** `FileStore` switches `CURRENT` atomically via temp + fsync + rename + `SHA256SUMS` verification; `RollbackGeneration` restores an earlier validated generation while preserving the live operational `Ledger`; concurrent readers, revokers, and builders pass `go -C ada test -race ./...`.

## Durable Obligation Boundary (`ada/obligation.go`, `ada/store.go`)

Separately from read-only projections, `ObligationHost` runs on `mater.NewWithOptions` (`mater.Obligation`) backed by pure-Go atomic `DurableStore`:

- Intake checks `mater.CheckRequestReplay` (`ReplayNew`, `ReplayIdentical`, `ReplayConflict`) before signaling.
- `Commit` validates `(OwnerEpoch, Revision, TaskGeneration)` via `mater.ValidateFence` and commits `DecisionKey`, cursor, and `OperationID`-addressed `OutboxSlot` entries atomically.
- Outbox dispatch enforces `CheckWitnessSeparation`, `WindowGate.TryApply` + `RawTracksRetained`, `VerifyPurpose`, and pre-I/O `BudgetLedger.Reserve` before marking `SlotSending` on disk.
- Restart recovery reconciles open `SlotSending` rows through `mater/effect.Recover` + `effect.Compare` (`RecordApplied`, `RecordRejected`, `Observe`, `RetrySame`, `Hold`), preserving holds on `Uncertain` lookups and keeping `OperationID` and receipts intact across model swaps.
