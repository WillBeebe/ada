# Ada–Eventum–Tatrix Reconciliation Bridge (`ada/tatrix/reconcile`)

`ada/tatrix/reconcile` connects Eventum durable local triggers (**T02**, `github.com/WillBeebe/eventum/trigger`) to both the standalone offline evaluator (**T03**, `github.com/WillBeebe/ada/adapters/localtrial`) and the Nectere loopback adapter (**T04**, `github.com/WillBeebe/ada/adapters/tatrix`) without creating a second decision database or background polling cron.

## Identifier Mapping (Plan Steps 1–5 & Exit Criteria -> Real Code)

| T05 Plan Step / Requirement | Real Ada / Eventum / Adapter Identifiers | Durable Store Reused |
|---|---|---|
| **Step 1:** Persist input fact / durable source ref; stable namespaced source identity; record pending delivery before acking non-replayable source | `reconcile.SourceEventID`, `reconcile.BuildFact`, `reconcile.Bridge.PersistSourceFact`, `trigger.LocalPort.RecordFact` / `PublishFact`, `ada.DurableStore.Intake` | Eventum SQLite journal + Ada `obligation_state.json` (`IntakeRecord`) |
| **Step 2:** Deliver wake -> re-read live graph, epoch, pause state, and stored facts under single campaign writer; old revisions cannot dispatch; dedup by assignment & `terminal_gen` | `reconcile.WakeExecutor.Start`, `reconcile.Bridge.ReconcileWake`, `tatrix.InspectCampaignSnapshot`, `tatrix.ErrStaleRevision`, `tatrix.StatsStore.Ingest`, `RolloutLedgerStore.PinnedEpochForExperiment` | `tatrix_state.json`, `tatrix_journal.jsonl`, `nectere_rollout_ledger.json`, Eventum `trigger.LocalPort.ReadCampaignFacts` |
| **Step 3:** Commit evidence + processing marker durably; advance Nectere cursor only after import or filtered disposition; never across unresolved gap; `product`-only filter; coalesced wake drains all facts | `tatrix.ImportEvidenceWithAffected`, `tatrix.RecordBridgeTrace`, `reconcile.FilterProductCompletion`, `adapters/tatrix.FeedConsumer.PollOnce`, `adapters/tatrix.IsAllowedProductSourceKind`, `PageDisposition` (`OnPageCommitted`), `FeedCursor.LastSeq` & `PollResult.CursorHeldByGaps`, `trigger.LocalHost.ReadCampaignFacts` | `tatrix_state.json` (`Observations`, `NodeTraces`, `LastWakeRef`), `tatrix_journal.jsonl`, `nectere_feed_cursor_<name>.json` |
| **Step 4:** Evaluate affected nodes only; reserve spend & record intent in Ada outbox before external work; look up unknown ops before retry; hold on ambiguity without durable dedup; strict traffic separation | `tatrix.RunWithOptions` (`RunOptions.ExpectedRevision`, `RunOptions.AffectedNodes`), `persistentMeta.ReservedSpend`, `ada.DurableStore.CommitDecisionAndSlots`, `ada.ObligationHost.DispatchPlanned` / `ReconcileSending`, `reconcile.Bridge.ReconcileUnknownOperation`, `reconcile.Bridge.DispatchManagedLaunch`, `adapters/localtrial.BuildTrial`, `adapters/tatrix.RolloutCoordinator` | `obligation_state.json` (`OutboxSlot`: `SlotPlanned` -> `SlotSending` -> `SlotApplied`/`SlotHeld`), `tatrix_state.json`, `<opID>.json`, `localtrial_receipts/<opID>.json` |
| **Step 5:** Ack against durable receipt / recoverable handoff; crash replay by same key; startup + bounded missed-wake catch-up; single-consumer cursor ownership during cutover/rollback | `trigger.FormatAckReceipt`, `trigger.LocalPort.AcknowledgeCampaign`, `reconcile.WakeExecutor.Lookup` / `Verify`, `reconcile.Bridge.StartupCatchUp` (`CatchUpOptions.MaxFacts`/`MaxFeedPages`, `CatchUpDirtyCampaigns`), `adapters/tatrix.FeedConsumer.ClaimCursorOwner` / `TransferCursorOwner` / `ReleaseCursorOwner` (`feed_lock_unix.go` + `ErrCursorOwnerConflict`) | Eventum SQLite (`CampaignWakeState.LastAckReceipt`, `DrainedThroughSeq`), `nectere_feed_cursor_<name>.json` (`OwnerID`), `nectere_feed_cursor_<name>.json.lock` |
| **Exit (`why` & missing evidence):** Surface `source`, `wake`, `revision`, `decision`, `op`, `result`, `rollback`; keep missing evidence `"unknown"`; paused ingests evidence without dispatch | `tatrix.Why`, `tatrix.WhyExplanation`, `reconcile.Bridge.Why`, `reconcile.ReconcileWhy`, `RolloutLedgerStore.FindByNode`, `tatrix.ImportEvidence` vs `tatrix.RunWithOptions` (`ErrCampaignPaused`) | `tatrix_state.json`, `tatrix_journal.jsonl`, `cas/index.json`, `obligation_state.json`, `nectere_rollout_ledger.json` |

## Cross-Repo Candidate Test Recipe (No Committed `replace`)

While `github.com/WillBeebe/eventum/trigger` (T02) is in a sibling candidate lane ahead of a tagged `eventum` release, run with an external scratch `go.work` referencing both `ada` and `eventum`:

```sh
GOWORK=/usr/local/google/home/wbeebe/.gemini/jetski/brain/145af3e5-98ef-40ef-b713-33eb92b20da9/scratch/t05.work \
  go test -race -shuffle=on -count=1 ./tatrix/reconcile/...
```

Existing offline `ada` packages (`ada`, `tatrix`, `adapters/localtrial`, `adapters/tatrix`, `cmd/ada`) continue to build and test cleanly under `GOWORK=off GOPROXY=off`.
