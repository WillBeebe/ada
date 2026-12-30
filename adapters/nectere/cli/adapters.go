package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/WillBeebe/ada"
	adaeventum "github.com/WillBeebe/ada/adapters/eventum"
	adanectere "github.com/WillBeebe/ada/adapters/nectere"
	"github.com/WillBeebe/ada/internal/adacli"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/memory"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
)

type adapterReport struct {
	Adapter                  string           `json:"adapter"`
	SlotsApplied             int              `json:"slotsApplied"`
	DuplicateExecutions      int              `json:"duplicateExecutions"`
	BudgetSpent              int64            `json:"budgetSpent"`
	BudgetHeld               int64            `json:"budgetHeld"`
	MemoryIndexed            int              `json:"memoryIndexed"`
	MemoryBuild              int              `json:"memoryBuild"`
	MemoryDigest             string           `json:"memoryDigest"`
	RebuildParity            bool             `json:"rebuildParity"`
	ReconciledEvents         int              `json:"reconciledEvents,omitempty"`
	Status                   string           `json:"status"`
	Mode                     string           `json:"mode,omitempty"`
	VetoMatrix               []a02VetoRow     `json:"vetoMatrix,omitempty"`
	CorrectionToReceiptTrace []a02TraceStep   `json:"correctionToReceiptTrace,omitempty"`
	TestedPins               *a02TestedPins   `json:"testedPins,omitempty"`
	AdapterProof             *a02AdapterProof `json:"adapterProof,omitempty"`
	Counters                 *a02Counters     `json:"counters,omitempty"`
	MissingCounters          []string         `json:"missingCounters,omitempty"`
}

// runEventumAdapter runs the live Eventum adapter demonstration, including its
// A02 paired-proof drill backed by a real local Nectere ReviewHost over
// authenticated loopback HTTP (this is not a pure-Eventum offline mode).
func runEventumAdapter(ctx context.Context, out io.Writer, stateDir string) error {
	report, err := verifyEventumAdapter(ctx, stateDir)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(map[string]any{
		"mode":   "eventum",
		"report": report,
		"status": report.Status,
	})
}

func runNectereAdapter(ctx context.Context, out io.Writer, stateDir string) error {
	report, err := verifyNectereAdapter(ctx, stateDir)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(map[string]any{
		"mode":   "nectere",
		"report": report,
		"status": report.Status,
	})
}

func runAdapters(ctx context.Context, out io.Writer, stateDir string) error {
	evDir, necDir := "", ""
	if stateDir != "" {
		evDir = filepath.Join(stateDir, "eventum")
		necDir = filepath.Join(stateDir, "nectere")
	}
	evReport, err := verifyEventumAdapter(ctx, evDir)
	if err != nil {
		return err
	}
	necReport, err := verifyNectereAdapter(ctx, necDir)
	if err != nil {
		return err
	}
	matrix, trace, proof, counters := mergeA02AdapterReports(evReport, necReport)
	return json.NewEncoder(out).Encode(map[string]any{
		"mode":                     "adapters",
		"evidenceMode":             a02EvidenceMode,
		"eventum":                  evReport,
		"nectere":                  necReport,
		"vetoMatrix":               matrix,
		"correctionToReceiptTrace": trace,
		"testedPins":               a02ReadTestedPins(),
		"adapterProof":             proof,
		"counters":                 counters,
		"missingCounters":          a02DefaultMissingCounters(),
		"status":                   "ok",
	})
}

func adapterWorkDir(stateDir, prefix string) (string, func(), error) {
	if stateDir != "" {
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			return "", nil, err
		}
		return stateDir, func() {}, nil
	}
	dir, err := os.MkdirTemp("", prefix)
	if err != nil {
		return "", nil, err
	}
	return dir, func() { _ = os.RemoveAll(dir) }, nil
}

func waitForSlots(ctx context.Context, store *ada.DurableStore, want int) error {
	deadline := time.Now().Add(3 * time.Second)
	for len(store.Slots()) < want {
		if err := ctx.Err(); err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for %d slots (got %d)", want, len(store.Slots()))
		}
		time.Sleep(2 * time.Millisecond)
	}
	return nil
}

func waitForSlotApplied(ctx context.Context, store *ada.DurableStore, index int) error {
	deadline := time.Now().Add(3 * time.Second)
	for {
		slots := store.Slots()
		if len(slots) > index && slots[index].Status == ada.SlotApplied {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for slot %d to become applied", index)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func newFinalizedGate() (*mater.WindowGate, error) {
	gate, err := mater.NewWindowGate("evidence")
	if err != nil {
		return nil, err
	}
	if err := gate.RecordFinal("evidence"); err != nil {
		return nil, err
	}
	return gate, nil
}

func startLocalReviewPortServer(handler http.Handler) (string, func(context.Context), error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	srv := &http.Server{Handler: handler}
	go func() { _ = srv.Serve(ln) }()
	stop := func(ctx context.Context) {
		shutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}
	return "http://" + ln.Addr().String(), stop, nil
}

func verifyEventumAdapter(ctx context.Context, stateDir string) (adapterReport, error) {
	dir, cleanup, err := adapterWorkDir(stateDir, "ada-live-eventum-*")
	if err != nil {
		return adapterReport{}, err
	}
	defer cleanup()

	const swarmID = "swm-cli-eventum"
	evDBPath := filepath.Join(dir, "eventum.db")
	obDir := filepath.Join(dir, "obligation")
	memDir1 := filepath.Join(dir, "memory-1")
	memDir2 := filepath.Join(dir, "memory-2")

	scope := mater.Scope{Tenant: "catena", Application: "ada-cli-eventum", Subject: swarmID, Kind: mater.Obligation}
	manifest := mater.ProfileManifest{
		Scope:             scope,
		ProfileVersion:    "v1",
		InputSchema:       "ada.intake/v1",
		OutputSchema:      "ada.proposal/v1",
		Limits:            adacli.DefaultLimits(),
		PermittedEvidence: []string{"eventum-reviewwatch"},
		AllowedRights:     []string{"plan", "dispatch"},
	}
	gate, err := newFinalizedGate()
	if err != nil {
		return adapterReport{}, err
	}

	// Step 1: Crash before Eventum resolution (AfterPrepareBeforeResolve).
	evStore1, err := reviewwatch.OpenSQLite(ctx, evDBPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		return adapterReport{}, err
	}
	crashPrepare := errors.New("cli-eventum: crash after prepare before resolve")
	rx1, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:          evStore1,
		DefaultSwarmID: swarmID,
		DefaultCost:    10,
		Faults: &adaeventum.Faults{
			AfterPrepareBeforeResolve: func(context.Context, string) error { return crashPrepare },
		},
	})
	if err != nil {
		_ = evStore1.Close()
		return adapterReport{}, err
	}
	obStore1, err := ada.OpenDurableStore(obDir, scope, 100)
	if err != nil {
		_ = evStore1.Close()
		return adapterReport{}, err
	}
	oh1, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:         obStore1,
		Manifest:      manifest,
		Receiver:      rx1,
		ModelVersion:  "cli-v1",
		WorkerFamily:  "family-a",
		WitnessFamily: "family-b",
	})
	if err != nil {
		_ = evStore1.Close()
		return adapterReport{}, err
	}
	p1, err := json.Marshal(adaeventum.RepairPayload{
		SwarmID:            swarmID,
		TaskName:           "cli-task-1",
		SlotID:             "slot-1",
		ExpectedEpoch:      1,
		ExpectedAssignment: "asg-1",
		ReasonRef:          "ada:cli:ev-1",
	})
	if err != nil {
		_ = evStore1.Close()
		return adapterReport{}, err
	}
	key1 := mater.RequestKey{Scope: scope, AuthSource: "cli", RequestID: "ev-cli-1"}
	bind1 := mater.RequestBinding{Destination: "eventum", Conversation: "cli", Purpose: "repair", BodyDigest: "sha256:evcli1"}
	spec1 := ada.IntakeSpec{SlotName: "ev-slot-1", ActionKind: "repair", Payload: string(p1), MaxCost: 20, InputDigest: "sha256:evin1"}
	if _, _, err := oh1.Submit(key1, bind1, spec1); err != nil {
		_ = evStore1.Close()
		return adapterReport{}, err
	}
	runErr1 := make(chan error, 1)
	go func() { runErr1 <- oh1.Run(ctx) }()
	if err := waitForSlots(ctx, obStore1, 1); err != nil {
		_ = oh1.Drain(ctx)
		<-runErr1
		_ = evStore1.Close()
		return adapterReport{}, err
	}
	if _, err := oh1.DispatchPlanned(ctx, gate, mater.NewPurposeProof(scope, bind1.Purpose, spec1.InputDigest)); !errors.Is(err, crashPrepare) {
		_ = oh1.Drain(ctx)
		<-runErr1
		_ = evStore1.Close()
		return adapterReport{}, fmt.Errorf("eventum phase 1 dispatch err = %v, want %v", err, crashPrepare)
	}
	if err := oh1.Drain(ctx); err != nil {
		_ = evStore1.Close()
		return adapterReport{}, err
	}
	if err := <-runErr1; err != nil {
		_ = evStore1.Close()
		return adapterReport{}, err
	}
	if err := evStore1.Close(); err != nil {
		return adapterReport{}, err
	}

	// Step 2: Reopen -> recover req1, dispatch req2 and crash AfterSendBeforeSettle.
	evStore2, err := reviewwatch.OpenSQLite(ctx, evDBPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		return adapterReport{}, err
	}
	rx2, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:          evStore2,
		DefaultSwarmID: swarmID,
		DefaultCost:    10,
	})
	if err != nil {
		_ = evStore2.Close()
		return adapterReport{}, err
	}
	obStore2, err := ada.OpenDurableStore(obDir, scope, 100)
	if err != nil {
		_ = evStore2.Close()
		return adapterReport{}, err
	}
	crashSettle := errors.New("cli-eventum: crash after send before settle")
	oh2, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:         obStore2,
		Manifest:      manifest,
		Receiver:      rx2,
		ModelVersion:  "cli-v2",
		WorkerFamily:  "family-a",
		WitnessFamily: "family-b",
		Faults: &ada.ObligationFaults{
			AfterSendBeforeSettle: func(string, ada.DeliveryReceipt) error { return crashSettle },
		},
	})
	if err != nil {
		_ = evStore2.Close()
		return adapterReport{}, err
	}
	runErr2 := make(chan error, 1)
	go func() { runErr2 <- oh2.Run(ctx) }()
	if err := waitForSlotApplied(ctx, obStore2, 0); err != nil {
		_ = oh2.Drain(ctx)
		<-runErr2
		_ = evStore2.Close()
		return adapterReport{}, err
	}

	p2, err := json.Marshal(adaeventum.RepairPayload{
		SwarmID:            swarmID,
		TaskName:           "cli-task-2",
		SlotID:             "slot-2",
		ExpectedEpoch:      1,
		ExpectedAssignment: "asg-2",
		ReasonRef:          "ada:cli:ev-2",
	})
	if err != nil {
		_ = oh2.Drain(ctx)
		<-runErr2
		_ = evStore2.Close()
		return adapterReport{}, err
	}
	key2 := mater.RequestKey{Scope: scope, AuthSource: "cli", RequestID: "ev-cli-2"}
	bind2 := mater.RequestBinding{Destination: "eventum", Conversation: "cli", Purpose: "repair", BodyDigest: "sha256:evcli2"}
	spec2 := ada.IntakeSpec{SlotName: "ev-slot-2", ActionKind: "repair", Payload: string(p2), MaxCost: 20, InputDigest: "sha256:evin2"}
	if _, _, err := oh2.Submit(key2, bind2, spec2); err != nil {
		_ = oh2.Drain(ctx)
		<-runErr2
		_ = evStore2.Close()
		return adapterReport{}, err
	}
	if err := waitForSlots(ctx, obStore2, 2); err != nil {
		_ = oh2.Drain(ctx)
		<-runErr2
		_ = evStore2.Close()
		return adapterReport{}, err
	}
	if _, err := oh2.DispatchPlanned(ctx, gate, mater.NewPurposeProof(scope, bind2.Purpose, spec2.InputDigest)); !errors.Is(err, crashSettle) {
		_ = oh2.Drain(ctx)
		<-runErr2
		_ = evStore2.Close()
		return adapterReport{}, fmt.Errorf("eventum phase 2 dispatch err = %v, want %v", err, crashSettle)
	}
	if err := oh2.Drain(ctx); err != nil {
		_ = evStore2.Close()
		return adapterReport{}, err
	}
	if err := <-runErr2; err != nil {
		_ = evStore2.Close()
		return adapterReport{}, err
	}
	if err := evStore2.Close(); err != nil {
		return adapterReport{}, err
	}

	// Step 3: Reopen -> recover req2 without duplicate execution + rebuild MemoryHost from PagedSource.
	evStore3, err := reviewwatch.OpenSQLite(ctx, evDBPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		return adapterReport{}, err
	}
	defer func() { _ = evStore3.Close() }()
	rx3, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:          evStore3,
		DefaultSwarmID: swarmID,
		DefaultCost:    10,
	})
	if err != nil {
		return adapterReport{}, err
	}
	obStore3, err := ada.OpenDurableStore(obDir, scope, 100)
	if err != nil {
		return adapterReport{}, err
	}
	oh3, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:         obStore3,
		Manifest:      manifest,
		Receiver:      rx3,
		ModelVersion:  "cli-v3",
		WorkerFamily:  "family-a",
		WitnessFamily: "family-b",
	})
	if err != nil {
		return adapterReport{}, err
	}
	runErr3 := make(chan error, 1)
	go func() { runErr3 <- oh3.Run(ctx) }()
	if err := waitForSlotApplied(ctx, obStore3, 1); err != nil {
		_ = oh3.Drain(ctx)
		<-runErr3
		return adapterReport{}, err
	}
	if err := oh3.Drain(ctx); err != nil {
		return adapterReport{}, err
	}
	if err := <-runErr3; err != nil {
		return adapterReport{}, err
	}

	slots := obStore3.Slots()
	dupExecs := rx3.Executions(slots[1].OperationID)
	if dupExecs != 0 {
		return adapterReport{}, fmt.Errorf("eventum duplicate executions = %d, want 0", dupExecs)
	}

	aud := ada.Audience{Tenant: "catena", Subject: swarmID, Principal: "cli", Conversation: "cli", Purpose: "repair", Task: "verify"}
	src1, err := adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{Store: evStore3, StorePath: evDBPath, SwarmID: swarmID, Audience: aud})
	if err != nil {
		return adapterReport{}, err
	}
	src2, err := adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{StorePath: evDBPath, SwarmID: swarmID, Audience: aud})
	if err != nil {
		return adapterReport{}, err
	}
	entry := memory.SourceEntry{
		SourceID:  "eventum-reviewwatch",
		Placement: "local-sqlite",
		Lineage:   "lin-cli-eventum",
		Role:      memory.RolePrimary,
		Writer:    "eventum",
		Required:  true,
	}
	now := time.Now().UTC().Truncate(time.Second)
	memManifest := memory.SourceManifest{
		ManifestID:     "cli-eventum-mem",
		Tenant:         aud.Tenant,
		Subject:        aud.Subject,
		PolicyRevision: "policy-v1",
		CreatedAt:      now,
		Sources:        []memory.SourceEntry{entry},
	}
	mh1, err := ada.OpenMemoryHost(memDir1, aud.Tenant, aud.Subject)
	if err != nil {
		return adapterReport{}, err
	}
	gen1, err := mh1.BuildGeneration(ctx, memManifest, map[string]memory.PagedSource{
		memory.SourceKey(entry.SourceID, entry.Placement): src1,
	}, memory.BuildOptions{PageSize: 2, AutoActivate: true, Now: now})
	if err != nil {
		return adapterReport{}, err
	}
	mh2, err := ada.OpenMemoryHost(memDir2, aud.Tenant, aud.Subject)
	if err != nil {
		return adapterReport{}, err
	}
	gen2, err := mh2.BuildGeneration(ctx, memManifest, map[string]memory.PagedSource{
		memory.SourceKey(entry.SourceID, entry.Placement): src2,
	}, memory.BuildOptions{PageSize: 2, AutoActivate: true, Now: now})
	if err != nil {
		return adapterReport{}, err
	}
	if gen1.Report.LogicalDigest != gen2.Report.LogicalDigest {
		return adapterReport{}, fmt.Errorf("eventum memory rebuild digest mismatch: %q vs %q", gen1.Report.LogicalDigest, gen2.Report.LogicalDigest)
	}
	if err := mh1.UpdateLedger(memory.Ledger{Checkpoint: "ev-cli-ledger", OpenDuty: "verify", UpdatedAt: now}); err != nil {
		return adapterReport{}, err
	}
	fw, err := mh1.FirstWake(aud, gen1.Pin, memory.FirstWakeOptions{MaxBytes: 16384, MaxItems: 16})
	if err != nil {
		return adapterReport{}, err
	}
	a02Res, err := runEventumA02Drill(ctx, filepath.Join(dir, "a02"))
	if err != nil {
		return adapterReport{}, err
	}
	return adapterReport{
		Adapter:                  "eventum",
		SlotsApplied:             len(slots),
		DuplicateExecutions:      dupExecs,
		BudgetSpent:              obStore3.Budget().Spent(),
		BudgetHeld:               obStore3.Budget().Held(),
		MemoryIndexed:            gen1.Report.Indexed,
		MemoryBuild:              fw.Build,
		MemoryDigest:             gen1.Report.LogicalDigest,
		RebuildParity:            true,
		Status:                   "ok",
		Mode:                     a02EvidenceMode,
		VetoMatrix:               a02Res.VetoMatrix,
		CorrectionToReceiptTrace: a02Res.Trace,
		TestedPins:               a02Res.Pins,
		AdapterProof:             a02Res.Proof,
		Counters:                 a02Res.Counters,
		MissingCounters:          a02Res.MissingCounters,
	}, nil
}

func verifyNectereAdapter(ctx context.Context, stateDir string) (adapterReport, error) {
	dir, cleanup, err := adapterWorkDir(stateDir, "ada-live-nectere-*")
	if err != nil {
		return adapterReport{}, err
	}
	defer cleanup()

	const (
		bearer    = "ada-cli-local-token"
		principal = "ada-cli-nectere"
	)
	outboxPath := filepath.Join(dir, "turnloop_outbox.db")
	hostDir := filepath.Join(dir, "nectere-host")
	obDir := filepath.Join(dir, "obligation")
	memDir1 := filepath.Join(dir, "memory-1")
	memDir2 := filepath.Join(dir, "memory-2")

	host, err := turnloopapi.OpenReviewHost(hostDir)
	if err != nil {
		return adapterReport{}, err
	}
	defer func() { _ = host.Close() }()

	sw, err := host.InitLocalSwarm(ctx, "Ada CLI Nectere Verification", "Verify live TurnLoop outbox + Watch & Repair Port")
	if err != nil {
		return adapterReport{}, err
	}
	swarmID := sw.SwarmID
	slot1Proj, err := host.CreateRepairableSlot(ctx, swarmID, "cli-verify-1", "cli-deliverable-1", "cli_process_crashed_1")
	if err != nil {
		return adapterReport{}, err
	}
	slot2Proj, err := host.CreateRepairableSlot(ctx, swarmID, "cli-verify-2", "cli-deliverable-2", "cli_process_crashed_2")
	if err != nil {
		return adapterReport{}, err
	}

	handler, closeSrv, err := host.NewHTTPHandler(bearer, map[string][]string{principal: {swarmID}})
	if err != nil {
		return adapterReport{}, err
	}
	defer closeSrv()

	baseURL, stopServer, err := startLocalReviewPortServer(handler)
	if err != nil {
		return adapterReport{}, err
	}
	defer stopServer(ctx)

	httpPort, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         baseURL,
		BearerToken:     bearer,
		CallerPrincipal: principal,
	})
	if err != nil {
		return adapterReport{}, err
	}

	scope := mater.Scope{Tenant: "catena", Application: "ada-cli-nectere", Subject: swarmID, Kind: mater.Obligation}
	manifest := mater.ProfileManifest{
		Scope:             scope,
		ProfileVersion:    "v1",
		InputSchema:       "ada.intake/v1",
		OutputSchema:      "ada.proposal/v1",
		Limits:            adacli.DefaultLimits(),
		PermittedEvidence: []string{"nectere-turnloop-outbox", "nectere-review-port"},
		AllowedRights:     []string{"plan", "dispatch"},
	}
	gate, err := newFinalizedGate()
	if err != nil {
		return adapterReport{}, err
	}

	// Step 1: Crash after Nectere's real TurnLoop outbox marks dispatched, before HTTP ReviewPort call.
	outbox1, err := turnloopapi.OpenOutboxStore(ctx, outboxPath)
	if err != nil {
		return adapterReport{}, err
	}
	if err := outbox1.CommitTurnObservation(ctx, turnloopapi.TurnObservation{
		Source:             "driver",
		EventID:            "cli-turn-1",
		SwarmID:            swarmID,
		Runtime:            "leaseworker",
		SessionIncarnation: "inc-cli-1",
		MemberName:         sw.WorkerName,
		MemberRole:         "worker",
		LogicalTurnID:      "cli-turn-1",
		Phase:              "post_turn",
		MonotonicSeq:       1,
		ObservedAt:         time.Now().UTC(),
	}); err != nil {
		_ = outbox1.Close()
		return adapterReport{}, err
	}
	crashBeforePort := errors.New("cli-nectere: crash after outbox dispatch before review port")
	rx1, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox:          outbox1,
		ReviewPort:      httpPort,
		DefaultSwarmID:  swarmID,
		CallerPrincipal: principal,
		DefaultCost:     12,
		Faults: &adanectere.Faults{
			AfterOutboxDispatch: func(context.Context, string) error { return crashBeforePort },
		},
	})
	if err != nil {
		_ = outbox1.Close()
		return adapterReport{}, err
	}
	obStore1, err := ada.OpenDurableStore(obDir, scope, 100)
	if err != nil {
		_ = outbox1.Close()
		return adapterReport{}, err
	}
	oh1, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:         obStore1,
		Manifest:      manifest,
		Receiver:      rx1,
		ModelVersion:  "cli-v1",
		WorkerFamily:  "family-a",
		WitnessFamily: "family-b",
	})
	if err != nil {
		_ = outbox1.Close()
		return adapterReport{}, err
	}
	p1, err := json.Marshal(adanectere.ActionPayload{
		SwarmID:            swarmID,
		Subject:            &slot1Proj.Subject,
		Slot:               &slot1Proj.Slot,
		ExpectedEpoch:      slot1Proj.Epoch,
		ExpectedAssignment: slot1Proj.CurrentAssignment.AssignmentID,
		ReasonCode:         evnectere.RepairReasonConfirmedTerminalLoss,
		ReasonRef:          "cli_process_crashed_1",
	})
	if err != nil {
		_ = outbox1.Close()
		return adapterReport{}, err
	}
	key1 := mater.RequestKey{Scope: scope, AuthSource: "cli", RequestID: "nec-cli-1"}
	bind1 := mater.RequestBinding{Destination: "nectere", Conversation: "cli", Purpose: "repair", BodyDigest: "sha256:neccli1"}
	spec1 := ada.IntakeSpec{SlotName: "nec-slot-1", ActionKind: "repair", Payload: string(p1), MaxCost: 20, InputDigest: "sha256:necin1"}
	if _, _, err := oh1.Submit(key1, bind1, spec1); err != nil {
		_ = outbox1.Close()
		return adapterReport{}, err
	}
	runErr1 := make(chan error, 1)
	go func() { runErr1 <- oh1.Run(ctx) }()
	if err := waitForSlots(ctx, obStore1, 1); err != nil {
		_ = oh1.Drain(ctx)
		<-runErr1
		_ = outbox1.Close()
		return adapterReport{}, err
	}
	if _, err := oh1.DispatchPlanned(ctx, gate, mater.NewPurposeProof(scope, bind1.Purpose, spec1.InputDigest)); !errors.Is(err, crashBeforePort) {
		_ = oh1.Drain(ctx)
		<-runErr1
		_ = outbox1.Close()
		return adapterReport{}, fmt.Errorf("nectere phase 1 dispatch err = %v, want %v", err, crashBeforePort)
	}
	if err := oh1.Drain(ctx); err != nil {
		_ = outbox1.Close()
		return adapterReport{}, err
	}
	if err := <-runErr1; err != nil {
		_ = outbox1.Close()
		return adapterReport{}, err
	}
	if err := outbox1.Close(); err != nil {
		return adapterReport{}, err
	}

	// Step 2: Reopen -> recover req1 via HTTP ReviewPort, dispatch req2 and crash AfterPortBeforePersist.
	outbox2, err := turnloopapi.OpenOutboxStore(ctx, outboxPath)
	if err != nil {
		return adapterReport{}, err
	}
	crashAfterPort := errors.New("cli-nectere: crash after review port before persist")
	var failAfterPort bool
	rx2, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox:          outbox2,
		ReviewPort:      httpPort,
		DefaultSwarmID:  swarmID,
		CallerPrincipal: principal,
		DefaultCost:     12,
		Faults: &adanectere.Faults{
			AfterPortBeforePersist: func(context.Context, string) error {
				if failAfterPort {
					return crashAfterPort
				}
				return nil
			},
		},
	})
	if err != nil {
		_ = outbox2.Close()
		return adapterReport{}, err
	}
	obStore2, err := ada.OpenDurableStore(obDir, scope, 100)
	if err != nil {
		_ = outbox2.Close()
		return adapterReport{}, err
	}
	oh2, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:         obStore2,
		Manifest:      manifest,
		Receiver:      rx2,
		ModelVersion:  "cli-v2",
		WorkerFamily:  "family-a",
		WitnessFamily: "family-b",
	})
	if err != nil {
		_ = outbox2.Close()
		return adapterReport{}, err
	}
	runErr2 := make(chan error, 1)
	go func() { runErr2 <- oh2.Run(ctx) }()
	if err := waitForSlotApplied(ctx, obStore2, 0); err != nil {
		_ = oh2.Drain(ctx)
		<-runErr2
		_ = outbox2.Close()
		return adapterReport{}, err
	}

	failAfterPort = true
	p2, err := json.Marshal(adanectere.ActionPayload{
		SwarmID:            swarmID,
		Subject:            &slot2Proj.Subject,
		Slot:               &slot2Proj.Slot,
		ExpectedEpoch:      slot2Proj.Epoch,
		ExpectedAssignment: slot2Proj.CurrentAssignment.AssignmentID,
		ReasonCode:         evnectere.RepairReasonConfirmedTerminalLoss,
		ReasonRef:          "cli_process_crashed_2",
	})
	if err != nil {
		_ = oh2.Drain(ctx)
		<-runErr2
		_ = outbox2.Close()
		return adapterReport{}, err
	}
	key2 := mater.RequestKey{Scope: scope, AuthSource: "cli", RequestID: "nec-cli-2"}
	bind2 := mater.RequestBinding{Destination: "nectere", Conversation: "cli", Purpose: "repair", BodyDigest: "sha256:neccli2"}
	spec2 := ada.IntakeSpec{SlotName: "nec-slot-2", ActionKind: "repair", Payload: string(p2), MaxCost: 20, InputDigest: "sha256:necin2"}
	if _, _, err := oh2.Submit(key2, bind2, spec2); err != nil {
		_ = oh2.Drain(ctx)
		<-runErr2
		_ = outbox2.Close()
		return adapterReport{}, err
	}
	if err := waitForSlots(ctx, obStore2, 2); err != nil {
		_ = oh2.Drain(ctx)
		<-runErr2
		_ = outbox2.Close()
		return adapterReport{}, err
	}
	if _, err := oh2.DispatchPlanned(ctx, gate, mater.NewPurposeProof(scope, bind2.Purpose, spec2.InputDigest)); !errors.Is(err, crashAfterPort) {
		_ = oh2.Drain(ctx)
		<-runErr2
		_ = outbox2.Close()
		return adapterReport{}, fmt.Errorf("nectere phase 2 dispatch err = %v, want %v", err, crashAfterPort)
	}
	if err := oh2.Drain(ctx); err != nil {
		_ = outbox2.Close()
		return adapterReport{}, err
	}
	if err := <-runErr2; err != nil {
		_ = outbox2.Close()
		return adapterReport{}, err
	}
	if err := outbox2.Close(); err != nil {
		return adapterReport{}, err
	}

	// Step 3: Reopen -> HTTP LookupRepair reconciles req2 with 0 duplicate executions + PagedSource rebuild.
	outbox3, err := turnloopapi.OpenOutboxStore(ctx, outboxPath)
	if err != nil {
		return adapterReport{}, err
	}
	defer func() { _ = outbox3.Close() }()
	rx3, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox:          outbox3,
		ReviewPort:      httpPort,
		DefaultSwarmID:  swarmID,
		CallerPrincipal: principal,
		DefaultCost:     12,
	})
	if err != nil {
		return adapterReport{}, err
	}
	obStore3, err := ada.OpenDurableStore(obDir, scope, 100)
	if err != nil {
		return adapterReport{}, err
	}
	oh3, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:         obStore3,
		Manifest:      manifest,
		Receiver:      rx3,
		ModelVersion:  "cli-v3",
		WorkerFamily:  "family-a",
		WitnessFamily: "family-b",
	})
	if err != nil {
		return adapterReport{}, err
	}
	runErr3 := make(chan error, 1)
	go func() { runErr3 <- oh3.Run(ctx) }()
	if err := waitForSlotApplied(ctx, obStore3, 1); err != nil {
		_ = oh3.Drain(ctx)
		<-runErr3
		return adapterReport{}, err
	}
	if err := oh3.Drain(ctx); err != nil {
		return adapterReport{}, err
	}
	if err := <-runErr3; err != nil {
		return adapterReport{}, err
	}

	slots := obStore3.Slots()
	dupExecs := rx3.Executions(slots[1].OperationID)
	if dupExecs != 0 {
		return adapterReport{}, fmt.Errorf("nectere duplicate executions = %d, want 0", dupExecs)
	}
	obsResp, err := httpPort.ObserveReviews(ctx, evnectere.ReviewScope{SwarmID: swarmID, CallerPrincipal: principal}, "")
	if err != nil {
		return adapterReport{}, err
	}

	aud := ada.Audience{Tenant: "catena", Subject: swarmID, Principal: "cli", Conversation: "cli", Purpose: "repair", Task: "verify"}
	src1, err := adanectere.NewPagedSource(adanectere.PagedSourceConfig{
		Outbox:     outbox3,
		ReviewPort: httpPort,
		SwarmID:    swarmID,
		Principal:  principal,
		Audience:   aud,
	})
	if err != nil {
		return adapterReport{}, err
	}
	src2, err := adanectere.NewPagedSource(adanectere.PagedSourceConfig{
		OutboxPath: outboxPath,
		ReviewPort: httpPort,
		SwarmID:    swarmID,
		Principal:  principal,
		Audience:   aud,
	})
	if err != nil {
		return adapterReport{}, err
	}
	entry := memory.SourceEntry{
		SourceID:  "nectere-turnloop",
		Placement: "local-sqlite",
		Lineage:   "lin-cli-nectere",
		Role:      memory.RolePrimary,
		Writer:    "nectere",
		Required:  true,
	}
	now := time.Now().UTC().Truncate(time.Second)
	memManifest := memory.SourceManifest{
		ManifestID:     "cli-nectere-mem",
		Tenant:         aud.Tenant,
		Subject:        aud.Subject,
		PolicyRevision: "policy-v1",
		CreatedAt:      now,
		Sources:        []memory.SourceEntry{entry},
	}
	mh1, err := ada.OpenMemoryHost(memDir1, aud.Tenant, aud.Subject)
	if err != nil {
		return adapterReport{}, err
	}
	gen1, err := mh1.BuildGeneration(ctx, memManifest, map[string]memory.PagedSource{
		memory.SourceKey(entry.SourceID, entry.Placement): src1,
	}, memory.BuildOptions{PageSize: 2, AutoActivate: true, Now: now})
	if err != nil {
		return adapterReport{}, err
	}
	mh2, err := ada.OpenMemoryHost(memDir2, aud.Tenant, aud.Subject)
	if err != nil {
		return adapterReport{}, err
	}
	gen2, err := mh2.BuildGeneration(ctx, memManifest, map[string]memory.PagedSource{
		memory.SourceKey(entry.SourceID, entry.Placement): src2,
	}, memory.BuildOptions{PageSize: 2, AutoActivate: true, Now: now})
	if err != nil {
		return adapterReport{}, err
	}
	if gen1.Report.LogicalDigest != gen2.Report.LogicalDigest {
		return adapterReport{}, fmt.Errorf("nectere memory rebuild digest mismatch: %q vs %q", gen1.Report.LogicalDigest, gen2.Report.LogicalDigest)
	}
	if err := mh1.UpdateLedger(memory.Ledger{Checkpoint: "nec-cli-ledger", OpenDuty: "verify", UpdatedAt: now}); err != nil {
		return adapterReport{}, err
	}
	fw, err := mh1.FirstWake(aud, gen1.Pin, memory.FirstWakeOptions{MaxBytes: 16384, MaxItems: 16})
	if err != nil {
		return adapterReport{}, err
	}
	a02Res, err := runNectereA02Drill(ctx, filepath.Join(dir, "a02"))
	if err != nil {
		return adapterReport{}, err
	}
	return adapterReport{
		Adapter:                  "nectere",
		SlotsApplied:             len(slots),
		DuplicateExecutions:      dupExecs,
		BudgetSpent:              obStore3.Budget().Spent(),
		BudgetHeld:               obStore3.Budget().Held(),
		MemoryIndexed:            gen1.Report.Indexed,
		MemoryBuild:              fw.Build,
		MemoryDigest:             gen1.Report.LogicalDigest,
		RebuildParity:            true,
		ReconciledEvents:         len(obsResp.Events),
		Status:                   "ok",
		Mode:                     a02EvidenceMode,
		VetoMatrix:               a02Res.VetoMatrix,
		CorrectionToReceiptTrace: a02Res.Trace,
		TestedPins:               a02Res.Pins,
		AdapterProof:             a02Res.Proof,
		Counters:                 a02Res.Counters,
		MissingCounters:          a02Res.MissingCounters,
	}, nil
}
