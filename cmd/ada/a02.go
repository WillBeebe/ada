package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"reflect"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/ada"
	adaeventum "github.com/WillBeebe/ada/adapters/eventum"
	adanectere "github.com/WillBeebe/ada/adapters/nectere"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/mater/obligation"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
)

const a02EvidenceMode = "local integration"

type a02VetoRow struct {
	ID              string   `json:"id"`
	Adapter         string   `json:"adapter"`
	Row             string   `json:"row"`
	Duty            string   `json:"duty"`
	AdaVerdict      string   `json:"adaVerdict"`
	RuntimeVerdict  string   `json:"runtimeVerdict"`
	AdaReason       string   `json:"adaReason,omitempty"`
	RuntimeReason   string   `json:"runtimeReason,omitempty"`
	RetainedReasons []string `json:"retainedReasons,omitempty"`
	Outcome         string   `json:"outcome"`
	KeepReservation bool     `json:"keepReservation"`
	Dispatched      bool     `json:"dispatched"`
	Mutations       int      `json:"mutations"`
}

type a02TraceStep struct {
	Seq         int    `json:"seq"`
	Adapter     string `json:"adapter"`
	Step        string `json:"step"`
	Outcome     string `json:"outcome"`
	OperationID string `json:"operationId,omitempty"`
	SlotStatus  string `json:"slotStatus,omitempty"`
	ReceiptRef  string `json:"receiptRef,omitempty"`
	Issuer      string `json:"issuer,omitempty"`
	Mutations   int    `json:"mutations"`
	Detail      string `json:"detail,omitempty"`
}

type a02ModulePin struct {
	Path           string `json:"path"`
	Version        string `json:"version"`
	Sum            string `json:"sum,omitempty"`
	Replaced       bool   `json:"replaced,omitempty"`
	ReplaceVersion string `json:"replaceVersion,omitempty"`
}

type a02TestedPins struct {
	GoVersion   string         `json:"goVersion"`
	MainPath    string         `json:"mainPath"`
	MainVersion string         `json:"mainVersion"`
	Modules     []a02ModulePin `json:"modules"`
}

type a02AdapterProof struct {
	CommitmentHostWired         bool     `json:"commitmentHostWired"`
	ReceiverIssuer              string   `json:"receiverIssuer,omitempty"`
	ReceiverIssuers             []string `json:"receiverIssuers,omitempty"`
	EventumSQLiteStore          bool     `json:"eventumSQLiteStore"`
	EventumReconciler           bool     `json:"eventumReconciler"`
	ReconcilerScopesRun         int      `json:"reconcilerScopesRun"`
	ReconcilerSnapshotUsed      bool     `json:"reconcilerSnapshotUsed"`
	ReconcilerObligations       int      `json:"reconcilerObligations"`
	NectereOutboxStore          bool     `json:"nectereOutboxStore"`
	NectereReviewHost           bool     `json:"nectereReviewHost"`
	EndpointKind                string   `json:"endpointKind"`
	LoopbackAuthenticated       bool     `json:"loopbackAuthenticated"`
	EphemeralBearerToken        bool     `json:"ephemeralBearerToken"`
	FakeTables                  int      `json:"fakeTables"`
	NewRawSQLInA02              int      `json:"newRawSQLInA02"`
	PublicInterfacesOnlyInA02   bool     `json:"publicInterfacesOnlyInA02"`
	IndependentTwoOperatorPilot bool     `json:"independentTwoOperatorPilot"`
	StoreTypes                  []string `json:"storeTypes"`
}

type a02Counters struct {
	Telemetry                *ada.CommitmentTelemetryReport `json:"telemetry,omitempty"`
	VetoRowsEvaluated        int                            `json:"vetoRowsEvaluated"`
	AllowCount               int                            `json:"allowCount"`
	RefuseCount              int                            `json:"refuseCount"`
	HoldCount                int                            `json:"holdCount"`
	AbstainCount             int                            `json:"abstainCount"`
	DispatchedCount          int                            `json:"dispatchedCount"`
	DuplicateDispatches      int                            `json:"duplicateDispatches"`
	LateReceiptsSettled      int                            `json:"lateReceiptsSettled"`
	ReconcilerPasses         int                            `json:"reconcilerPasses"`
	ReviewPortRepairs        int                            `json:"reviewPortRepairs"`
	ReviewPortLookups        int                            `json:"reviewPortLookups"`
	ReviewPortSnapshots      int                            `json:"reviewPortSnapshots"`
	WallClockPairedLatencyNs *int64                         `json:"wallClockPairedLatencyNs"`
	CrossHostPartitionRTTNs  *int64                         `json:"crossHostPartitionRTTNs"`
	PeakRSSBytes             *int64                         `json:"peakRSSBytes"`
}

type a02DrillResult struct {
	VetoMatrix      []a02VetoRow
	Trace           []a02TraceStep
	Pins            *a02TestedPins
	Proof           *a02AdapterProof
	Counters        *a02Counters
	MissingCounters []string
}

type a02FixedClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *a02FixedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *a02FixedClock) Set(t time.Time) {
	c.mu.Lock()
	c.now = t.UTC()
	c.mu.Unlock()
}

type a02CountingPort struct {
	inner     evnectere.ReviewPort
	repairs   atomic.Int64
	lookups   atomic.Int64
	snapshots atomic.Int64
}

func (p *a02CountingPort) ReviewCapabilities(ctx context.Context) (evnectere.ReviewPortCapabilities, error) {
	return p.inner.ReviewCapabilities(ctx)
}

func (p *a02CountingPort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, after evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	return p.inner.ObserveReviews(ctx, scope, after)
}

func (p *a02CountingPort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	p.snapshots.Add(1)
	return p.inner.SnapshotReviews(ctx, scope)
}

func (p *a02CountingPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	p.repairs.Add(1)
	return p.inner.RepairPendingSlot(ctx, req)
}

func (p *a02CountingPort) LookupRepair(ctx context.Context, scope evnectere.ReviewScope, effectKey, expectedDigest string) (evnectere.RepairLookupResult, error) {
	p.lookups.Add(1)
	return p.inner.LookupRepair(ctx, scope, effectKey, expectedDigest)
}

type a02PinnedSnapPort struct {
	evnectere.ReviewPort
	capturedAt time.Time
}

func (p *a02PinnedSnapPort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	snap, err := p.ReviewPort.SnapshotReviews(ctx, scope)
	if err != nil {
		return snap, err
	}
	snap.CapturedAt = p.capturedAt
	return snap, nil
}

func a02RandomToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func a02UnavailableLoopbackPort(principal, bearer string) (evnectere.ReviewPort, func(context.Context), error) {
	baseURL, stop, err := startLocalReviewPortServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"runtime review host offline"}`))
	}))
	if err != nil {
		return nil, nil, err
	}
	port, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         baseURL,
		BearerToken:     bearer,
		CallerPrincipal: principal,
		RequestTimeout:  500 * time.Millisecond,
	})
	if err != nil {
		stop(context.Background())
		return nil, nil, err
	}
	return port, stop, nil
}

func a02DefaultMissingCounters() []string {
	return []string{
		"wall_clock_paired_latency_ns", "cross_host_network_partition_rtt_ns",
		"independent_two_operator_pilot_checks", "peak_rss_bytes", "allocs_per_pass_benchmark",
		"receiver_changes_via_commitment_telemetry", "remote_non_loopback_network_rtt_ns",
	}
}

func a02ReadTestedPins() *a02TestedPins {
	pins := &a02TestedPins{}
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return pins
	}
	pins.GoVersion = bi.GoVersion
	pins.MainPath = bi.Main.Path
	pins.MainVersion = bi.Main.Version
	mods := make([]a02ModulePin, 0, len(bi.Deps))
	for _, d := range bi.Deps {
		if d == nil {
			continue
		}
		if !strings.HasPrefix(d.Path, "github.com/WillBeebe/") && d.Path != "modernc.org/sqlite" {
			continue
		}
		mp := a02ModulePin{
			Path:    d.Path,
			Version: d.Version,
			Sum:     d.Sum,
		}
		if d.Replace != nil {
			mp.Replaced = true
			// Never emit d.Replace.Path (may contain a local filesystem path under go.work).
			mp.ReplaceVersion = d.Replace.Version
		}
		mods = append(mods, mp)
	}
	sort.Slice(mods, func(i, j int) bool { return mods[i].Path < mods[j].Path })
	pins.Modules = mods
	return pins
}

func a02Intake(id, dest string, cost, available, ceiling int64, obsState string, obsStatus kernel.SourceStatus, allowed, revoked bool, readingRef string) ada.CommitmentIntake {
	return ada.CommitmentIntake{
		Commitment: ada.PendingCommitment{
			ID:            id,
			Destination:   dest,
			Purpose:       ada.PurposeFollowup,
			Status:        "pending",
			DueAt:         100,
			EstimatedCost: cost,
			PayloadDigest: "sha256:" + id,
		},
		Observation: ada.DueObservation{
			ObservedAt: 150,
			State:      obsState,
			ReadingRef: readingRef,
		},
		Budget: ada.BudgetState{
			Available: available,
			Ceiling:   ceiling,
		},
		Permission: ada.OperatorPermission{
			Allowed:      allowed,
			Revoked:      revoked,
			Purpose:      ada.PurposeFollowup,
			PrincipalRef: "operator-a02",
		},
		ObservationStatus: obsStatus,
	}
}

func a02WaitCondition(ctx context.Context, label string, cond func() bool) error {
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("a02 timed out waiting for %s", label)
		}
		time.Sleep(2 * time.Millisecond)
	}
	return nil
}

func a02OpenHost(ctx context.Context, dir string, scope mater.Scope, rx ada.Receiver, issuer string, tel *ada.CommitmentTelemetryRecorder, faults *ada.ObligationFaults) (*ada.DurableStore, *ada.CommitmentHost, func() error, error) {
	st, err := ada.OpenDurableStore(dir, scope, 100)
	if err != nil {
		return nil, nil, nil, err
	}
	ch, err := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: st, Manifest: ada.DefaultCommitmentManifest(scope, "v1", nil),
		Receiver: rx, ExpectedIssuer: issuer, SlotCeiling: 50, Telemetry: tel, Faults: faults,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	stop, _ := a02StartHost(ctx, ch)
	return st, ch, stop, nil
}

func a02StartHost(ctx context.Context, h *ada.CommitmentHost) (func() error, <-chan error) {
	errCh := make(chan error, 1)
	go func() { errCh <- h.Run(ctx) }()
	stop := func() error {
		dErr := h.Drain(ctx)
		rErr := <-errCh
		if dErr != nil {
			return dErr
		}
		return rErr
	}
	return stop, errCh
}

func a02RecordRow(counters *a02Counters, rows *[]a02VetoRow, id, adapter string, dec adaeventum.DualVetoDecision, mutations int) {
	*rows = append(*rows, a02VetoRow{
		ID:              id,
		Adapter:         adapter,
		Row:             dec.Row,
		Duty:            string(dec.Duty),
		AdaVerdict:      string(dec.AdaVerdict),
		RuntimeVerdict:  string(dec.RuntimeVerdict),
		AdaReason:       dec.AdaReason,
		RuntimeReason:   dec.RuntimeReason,
		RetainedReasons: dec.RetainedReasons,
		Outcome:         string(dec.Outcome),
		KeepReservation: dec.KeepReservation,
		Dispatched:      dec.Dispatched,
		Mutations:       mutations,
	})
	counters.VetoRowsEvaluated++
	switch dec.Outcome {
	case adaeventum.VetoAllow:
		counters.AllowCount++
	case adaeventum.VetoRefuse:
		counters.RefuseCount++
	case adaeventum.VetoHold:
		counters.HoldCount++
	case adaeventum.VetoAbstain:
		counters.AbstainCount++
	}
	if dec.Dispatched {
		counters.DispatchedCount++
	}
}

type a02DrillEnv struct {
	host        *turnloopapi.ReviewHost
	swarmID     string
	slotAllow   evnectere.ReviewSlotProjection
	slotTrace   evnectere.ReviewSlotProjection
	cp          *a02CountingPort
	badPort     evnectere.ReviewPort
	offlinePort evnectere.ReviewPort
	stalePort   evnectere.ReviewPort
	pinnedAt    time.Time
	closeFn     func(context.Context)
}

func a02OpenDrillEnv(ctx context.Context, baseDir, title, tag, namespace, principal string) (*a02DrillEnv, error) {
	bearer, err := a02RandomToken()
	if err != nil {
		return nil, err
	}
	badBearer, err := a02RandomToken()
	if err != nil {
		return nil, err
	}
	host, err := turnloopapi.OpenReviewHost(filepath.Join(baseDir, "review-host"))
	if err != nil {
		return nil, err
	}
	closeHost := func() { _ = host.Close() }
	sw, err := host.InitLocalSwarm(ctx, title, "Local integration dual-veto drill")
	if err != nil {
		closeHost()
		return nil, err
	}
	slotAllow, err := host.CreateRepairableSlot(ctx, sw.SwarmID, "a02-"+tag+"-allow", tag+"-allow", "loss_allow")
	if err != nil {
		closeHost()
		return nil, err
	}
	slotTrace, err := host.CreateRepairableSlot(ctx, sw.SwarmID, "a02-"+tag+"-trace", tag+"-trace", "loss_trace")
	if err != nil {
		closeHost()
		return nil, err
	}
	handler, closeSrv, err := host.NewHTTPHandler(bearer, map[string][]string{principal: {sw.SwarmID}})
	if err != nil {
		closeHost()
		return nil, err
	}
	baseURL, stopSrv, err := startLocalReviewPortServer(handler)
	if err != nil {
		closeSrv()
		closeHost()
		return nil, err
	}
	offlinePort, stopOffline, err := a02UnavailableLoopbackPort(principal, bearer)
	if err != nil {
		stopSrv(ctx)
		closeSrv()
		closeHost()
		return nil, err
	}
	cleanup := func(c context.Context) {
		stopOffline(c)
		stopSrv(c)
		closeSrv()
		closeHost()
	}
	rawPort, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{BaseURL: baseURL, BearerToken: bearer, CallerPrincipal: principal})
	if err != nil {
		cleanup(ctx)
		return nil, err
	}
	badPort, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{BaseURL: baseURL, BearerToken: badBearer, CallerPrincipal: principal})
	if err != nil {
		cleanup(ctx)
		return nil, err
	}
	cp := &a02CountingPort{inner: rawPort}
	snap0, err := cp.SnapshotReviews(ctx, evnectere.ReviewScope{Namespace: namespace, SwarmID: sw.SwarmID, CallerPrincipal: principal})
	if err != nil {
		cleanup(ctx)
		return nil, err
	}
	pinnedAt := snap0.CapturedAt.UTC()
	return &a02DrillEnv{
		host: host, swarmID: sw.SwarmID, slotAllow: slotAllow, slotTrace: slotTrace,
		cp: cp, badPort: badPort, offlinePort: offlinePort,
		stalePort: &a02PinnedSnapPort{ReviewPort: cp, capturedAt: pinnedAt},
		pinnedAt:  pinnedAt, closeFn: cleanup,
	}, nil
}

func runEventumA02Drill(ctx context.Context, baseDir string) (a02DrillResult, error) {
	const (
		namespace = "catena-a02"
		principal = "ada-eventum-a02"
		maxAge    = 30 * time.Second
	)
	env, err := a02OpenDrillEnv(ctx, baseDir, "Ada A02 Eventum Drill", "ev", namespace, principal)
	if err != nil {
		return a02DrillResult{}, err
	}
	defer env.closeFn(ctx)
	host, slotAllow, slotTrace := env.host, env.slotAllow, env.slotTrace
	cp, badPort, offlinePort, stalePort, pinnedAt := env.cp, env.badPort, env.offlinePort, env.stalePort, env.pinnedAt
	sw := struct{ SwarmID string }{SwarmID: env.swarmID}

	evStore, err := reviewwatch.OpenSQLite(ctx, filepath.Join(baseDir, "eventum-a02.db"), reviewwatch.SQLiteOptions{})
	if err != nil {
		return a02DrillResult{}, err
	}
	defer func() { _ = evStore.Close() }()

	mkPayload := func(proj evnectere.ReviewSlotProjection, ref string) adaeventum.RepairPayload {
		return adaeventum.RepairPayload{
			Namespace:          namespace,
			SwarmID:            sw.SwarmID,
			Subject:            &proj.Subject,
			Slot:               &proj.Slot,
			ExpectedEpoch:      proj.Epoch,
			ExpectedAssignment: proj.CurrentAssignment.AssignmentID,
			ReasonCode:         evnectere.RepairReasonConfirmedTerminalLoss,
			ReasonRef:          ref,
		}
	}
	targets := map[string]adaeventum.RepairPayload{
		"cmt-ev-allow": mkPayload(slotAllow, "a02_ev_allow"),
		"cmt-ev-trace": mkPayload(slotTrace, "a02_ev_trace"),
	}
	resolve := func(_ context.Context, sl ada.OutboxSlot) (adaeventum.RepairPayload, bool, error) {
		fr, ferr := adaeventum.DecodeFollowupRequest(sl)
		if ferr != nil {
			return adaeventum.RepairPayload{}, false, ferr
		}
		tp, ok := targets[fr.CommitmentID]
		return tp, ok, nil
	}

	freshAuth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: cp, RequireRepairCap: true})
	denyAuth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: badPort, RequireRepairCap: true})
	offlineAuth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: offlinePort, RequireRepairCap: true})
	staleClk := &a02FixedClock{now: pinnedAt.Add(maxAge)}
	staleAuth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: stalePort, Clock: staleClk, MaxAge: maxAge, RequireRepairCap: true})

	rx, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore, Port: cp, Namespace: namespace, DefaultSwarmID: sw.SwarmID,
		CallerPrincipal: principal, DefaultCost: 10, ResolveTarget: resolve, Authority: freshAuth,
	})
	if err != nil {
		return a02DrillResult{}, err
	}

	tel, err := ada.NewCommitmentTelemetryRecorder(a02EvidenceMode, "eventum-a02", ada.LegacyDecisionClassifierID, "ada.commitment.fari")
	if err != nil {
		return a02DrillResult{}, err
	}
	gate, err := newFinalizedGate()
	if err != nil {
		return a02DrillResult{}, err
	}
	counters := &a02Counters{}
	var rows []a02VetoRow
	mkEnv := func(id, opID, slotID string, size int64) adaeventum.AuthorityEnvelope {
		return adaeventum.AuthorityEnvelope{
			Namespace: namespace, Schema: adaeventum.AuthorityEnvelopeSchemaV1,
			Principal: principal, Purpose: ada.PurposeFollowup, Generation: 1,
			SwarmID: sw.SwarmID, OperationID: opID, SlotID: slotID, Label: id, PayloadSize: size,
		}
	}

	// Row 1: Allow x Allow (live CommitmentHost -> Receiver -> loopback ReviewHost).
	scope1 := mater.Scope{Tenant: namespace, Application: "ada-a02-ev-r1", Subject: sw.SwarmID, Kind: mater.Obligation}
	st1, ch1, stop1, err := a02OpenHost(ctx, filepath.Join(baseDir, "st-r1"), scope1, rx, "ada-eventum", tel, nil)
	if err != nil {
		return a02DrillResult{}, err
	}
	inAllow := a02Intake("cmt-ev-allow", "eventum", 10, 100, 50, "due", kernel.SourceValid, true, false, "read-r1")
	key1, _, _, err := ch1.BuildCommitmentRequest("a02", "req-ev-r1", inAllow)
	if err != nil {
		_ = stop1()
		return a02DrillResult{}, err
	}
	if _, _, err := ch1.Submit("a02", "req-ev-r1", inAllow); err != nil {
		_ = stop1()
		return a02DrillResult{}, err
	}
	if err := a02WaitCondition(ctx, "ev row1 slot", func() bool { return len(st1.Slots()) == 1 }); err != nil {
		_ = stop1()
		return a02DrillResult{}, err
	}
	sl1 := st1.Slots()[0]
	beforeRepairs := cp.repairs.Load()
	dec1, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch1, Gate: gate, Proof: mater.NewPurposeProof(scope1, ada.PurposeFollowup, sl1.InputDigest),
		Duty: adaeventum.DutyCommitted, Envelope: mkEnv("row1", sl1.OperationID, slotAllow.Slot.SlotID, int64(len(sl1.Payload))),
		OperationID: sl1.OperationID, RequestKey: key1, Authority: freshAuth,
	})
	if err != nil || !dec1.Dispatched || dec1.Outcome != adaeventum.VetoAllow {
		_ = stop1()
		return a02DrillResult{}, fmt.Errorf("eventum row1 allow x allow failed: dec=%+v err=%v", dec1, err)
	}
	a02RecordRow(counters, &rows, "row1_allow_x_allow", "eventum", dec1, int(cp.repairs.Load()-beforeRepairs))
	if err := stop1(); err != nil {
		return a02DrillResult{}, err
	}

	// Rows 2-4 + Row 5 subcases (using slotTrace prior to trace dispatch; zero mutations permitted).
	scopeM := mater.Scope{Tenant: namespace, Application: "ada-a02-ev-matrix", Subject: sw.SwarmID, Kind: mater.Obligation}
	stM, chM, stopM, err := a02OpenHost(ctx, filepath.Join(baseDir, "st-matrix"), scopeM, rx, "ada-eventum", tel, nil)
	if err != nil {
		return a02DrillResult{}, err
	}
	inTrace := a02Intake("cmt-ev-trace", "eventum", 10, 100, 50, "due", kernel.SourceValid, true, false, "read-m")
	keyM, _, _, _ := chM.BuildCommitmentRequest("a02", "req-ev-m", inTrace)
	if _, _, err := chM.Submit("a02", "req-ev-m", inTrace); err != nil {
		_ = stopM()
		return a02DrillResult{}, err
	}
	if err := a02WaitCondition(ctx, "ev matrix slot", func() bool { return len(stM.Slots()) == 1 }); err != nil {
		_ = stopM()
		return a02DrillResult{}, err
	}
	slM := stM.Slots()[0]
	proofM := mater.NewPurposeProof(scopeM, ada.PurposeFollowup, slM.InputDigest)
	traceTarget := mkPayload(slotTrace, "a02_ev_trace")
	evalNow := pinnedAt.Add(maxAge)
	inRefuseDenied := a02Intake("cmt-ev-deny", "eventum", 10, 100, 50, "due", kernel.SourceValid, false, false, "read-d")
	inRefuseRevoked := a02Intake("cmt-ev-rev", "eventum", 10, 100, 50, "due", kernel.SourceValid, true, true, "read-rv")
	inMissing := a02Intake("cmt-ev-miss", "eventum", 10, 100, 50, "due", kernel.SourceMissing, true, false, "read-ms")

	type matrixCase struct {
		id     string
		req    adaeventum.DispatchVetoRequest
		want   adaeventum.VetoOutcome
		target *adaeventum.RepairPayload
	}
	cases := []matrixCase{
		{
			id: "row2_refuse_x_allow", want: adaeventum.VetoRefuse, target: &traceTarget,
			req: adaeventum.DispatchVetoRequest{Host: chM, Duty: adaeventum.DutyAdmission, Intake: &inRefuseDenied, Authority: freshAuth, Now: evalNow},
		},
		{
			id: "row3_allow_x_refuse", want: adaeventum.VetoRefuse,
			req: adaeventum.DispatchVetoRequest{Host: chM, Gate: gate, Proof: proofM, Duty: adaeventum.DutyCommitted, OperationID: slM.OperationID, RequestKey: keyM, Authority: denyAuth, Now: evalNow},
		},
		{
			id: "row4_refuse_x_refuse", want: adaeventum.VetoRefuse, target: &traceTarget,
			req: adaeventum.DispatchVetoRequest{Host: chM, Duty: adaeventum.DutyAdmission, Intake: &inRefuseRevoked, Authority: denyAuth, Now: evalNow},
		},
		{
			id: "row5a_ada_missing_x_allow_admission", want: adaeventum.VetoAbstain, target: &traceTarget,
			req: adaeventum.DispatchVetoRequest{Host: chM, Duty: adaeventum.DutyAdmission, Intake: &inMissing, Authority: freshAuth, Now: evalNow},
		},
		{
			id: "row5b_ada_missing_x_refuse_committed", want: adaeventum.VetoHold, target: &traceTarget,
			req: adaeventum.DispatchVetoRequest{Host: chM, Gate: gate, Proof: proofM, Duty: adaeventum.DutyCommitted, OperationID: "op-missing-slot", Authority: denyAuth, Now: evalNow},
		},
		{
			id: "row5c_ada_stale_boundary_x_allow_admission", want: adaeventum.VetoAbstain, target: &traceTarget,
			req: adaeventum.DispatchVetoRequest{Host: chM, Duty: adaeventum.DutyAdmission, Intake: &inTrace, AdaExpiresAt: evalNow, Authority: freshAuth, Now: evalNow},
		},
		{
			id: "row5d_ada_stale_boundary_x_refuse_committed", want: adaeventum.VetoHold,
			req: adaeventum.DispatchVetoRequest{Host: chM, Gate: gate, Proof: proofM, Duty: adaeventum.DutyCommitted, OperationID: slM.OperationID, RequestKey: keyM, AdaExpiresAt: evalNow, Authority: denyAuth, Now: evalNow},
		},
		{
			id: "row5e_runtime_missing_x_allow_committed", want: adaeventum.VetoHold,
			req: adaeventum.DispatchVetoRequest{Host: chM, Gate: gate, Proof: proofM, Duty: adaeventum.DutyCommitted, OperationID: slM.OperationID, RequestKey: keyM, Authority: offlineAuth, Now: evalNow},
		},
		{
			id: "row5f_runtime_missing_x_refuse_admission", want: adaeventum.VetoAbstain, target: &traceTarget,
			req: adaeventum.DispatchVetoRequest{Host: chM, Duty: adaeventum.DutyAdmission, Intake: &inRefuseDenied, Authority: offlineAuth, Now: evalNow},
		},
		{
			id: "row5g_runtime_stale_boundary_x_allow_in_flight", want: adaeventum.VetoHold,
			req: adaeventum.DispatchVetoRequest{Host: chM, Gate: gate, Proof: proofM, Duty: adaeventum.DutyInFlight, OperationID: slM.OperationID, RequestKey: keyM, Authority: staleAuth, Now: evalNow},
		},
		{
			id: "row5h_runtime_stale_boundary_x_refuse_admission", want: adaeventum.VetoAbstain, target: &traceTarget,
			req: adaeventum.DispatchVetoRequest{Host: chM, Duty: adaeventum.DutyAdmission, Intake: &inRefuseRevoked, Authority: staleAuth, Now: evalNow},
		},
	}
	for _, tc := range cases {
		tc.req.Envelope = mkEnv(tc.id, tc.req.OperationID, slotTrace.Slot.SlotID, 64)
		tc.req.RepairTarget = tc.target
		before := cp.repairs.Load()
		dec, derr := rx.DispatchWithVeto(ctx, tc.req)
		muts := int(cp.repairs.Load() - before)
		if derr != nil || dec.Outcome != tc.want || dec.Dispatched || muts != 0 {
			_ = stopM()
			return a02DrillResult{}, fmt.Errorf("eventum %s: dec=%+v muts=%d err=%v (want outcome=%s dispatched=false muts=0)", tc.id, dec, muts, derr, tc.want)
		}
		a02RecordRow(counters, &rows, tc.id, "eventum", dec, muts)
	}
	if err := stopM(); err != nil {
		return a02DrillResult{}, err
	}

	// Correction-to-receipt trace + late receipt under original ID + reviewwatch.Reconciler.
	scopeT := mater.Scope{Tenant: namespace, Application: "ada-a02-ev-trace", Subject: sw.SwarmID, Kind: mater.Obligation}
	stT, err := ada.OpenDurableStore(filepath.Join(baseDir, "st-trace"), scopeT, 100)
	if err != nil {
		return a02DrillResult{}, err
	}
	crashSettle := errors.New("a02: interrupted after send before settle")
	chT, err := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: stT, Manifest: ada.DefaultCommitmentManifest(scopeT, "v1", nil),
		Receiver: rx, ExpectedIssuer: "ada-eventum", SlotCeiling: 50, Telemetry: tel,
		Faults: &ada.ObligationFaults{
			AfterSendBeforeSettle: func(string, ada.DeliveryReceipt) error { return crashSettle },
		},
	})
	if err != nil {
		return a02DrillResult{}, err
	}
	stopT, _ := a02StartHost(ctx, chT)
	var trace []a02TraceStep
	addStep := func(step, outcome, opID, status, rcptRef, detail string, muts int) {
		trace = append(trace, a02TraceStep{
			Seq: len(trace) + 1, Adapter: "eventum", Step: step, Outcome: outcome,
			OperationID: opID, SlotStatus: status, ReceiptRef: rcptRef, Issuer: rx.Issuer(),
			Mutations: muts, Detail: detail,
		})
	}

	// 1. Initial missing observation -> abstain.
	inMissT := a02Intake("cmt-ev-trace", "eventum", 10, 100, 50, "unknown", kernel.SourceMissing, true, false, "read-t0")
	keyMiss, _, _, _ := chT.BuildCommitmentRequest("a02", "req-ev-t0", inMissT)
	if _, _, err := chT.Submit("a02", "req-ev-t0", inMissT); err != nil {
		_ = stopT()
		return a02DrillResult{}, err
	}
	if err := a02WaitCondition(ctx, "ev trace abstain", func() bool {
		d, ok := chT.LookupDecision(keyMiss)
		return ok && d.Assignment != nil && d.Assignment.Disposition == ada.DispositionAbstain
	}); err != nil {
		_ = stopT()
		return a02DrillResult{}, err
	}
	addStep("initial_missing_abstain", "abstain", "", "", "", "missing observation produced 0 slots", 0)

	// 2. Corrected follow-up evidence -> planned slot.
	inCorr := a02Intake("cmt-ev-trace", "eventum", 10, 100, 50, "due", kernel.SourceValid, true, false, "read-t1")
	inCorr.FollowUp = true
	keyCorr, _, _, _ := chT.BuildCommitmentRequest("a02", "req-ev-t1", inCorr)
	if _, _, err := chT.Submit("a02", "req-ev-t1", inCorr); err != nil {
		_ = stopT()
		return a02DrillResult{}, err
	}
	if err := a02WaitCondition(ctx, "ev trace corrected slot", func() bool { return len(stT.Slots()) == 1 }); err != nil {
		_ = stopT()
		return a02DrillResult{}, err
	}
	slT := stT.Slots()[0]
	origOpID := slT.OperationID
	addStep("evidence_corrected_admitted", "followup", origOpID, string(slT.Status), "", "corrected observation emitted single slot", 0)

	// 3. Dispatch interrupted after send before settle.
	beforeTrace := cp.repairs.Load()
	_, derr := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: chT, Gate: gate, Proof: mater.NewPurposeProof(scopeT, ada.PurposeFollowup, slT.InputDigest),
		Duty: adaeventum.DutyCommitted, Envelope: mkEnv("trace", origOpID, slotTrace.Slot.SlotID, int64(len(slT.Payload))),
		OperationID: origOpID, RequestKey: keyCorr, Authority: freshAuth,
	})
	if !errors.Is(derr, crashSettle) {
		_ = stopT()
		return a02DrillResult{}, fmt.Errorf("eventum trace dispatch err=%v, want crashSettle", derr)
	}
	traceMuts := int(cp.repairs.Load() - beforeTrace)
	curT, _ := chT.LookupSlot(origOpID)
	addStep("dispatched_interrupted_before_settle", "interrupted", origOpID, string(curT.Status), "", "AfterSendBeforeSettle fault after real repair", traceMuts)

	// 4. Revoke profile rights after dispatch; confirm new work refused.
	revManifest := ada.DefaultCommitmentManifest(scopeT, "v2-revoked", []string{"plan", "reconcile"})
	if err := chT.UpdateProfile(revManifest); err != nil {
		_ = stopT()
		return a02DrillResult{}, err
	}
	postRevAda := adaeventum.AssessAdaAdmission(chT, &inCorr, time.Now().UTC(), time.Time{})
	if postRevAda.Verdict != adaeventum.VerdictRefuse {
		_ = stopT()
		return a02DrillResult{}, fmt.Errorf("eventum post-revoke admission = %+v, want refuse", postRevAda)
	}
	addStep("post_dispatch_policy_revoked", "refuse", origOpID, string(curT.Status), "", postRevAda.Reason, 0)

	// 5. Verified late receipt settles under original OperationID with zero duplicate send.
	_, rcpt, lerr := rx.Lookup(ctx, origOpID)
	if lerr != nil || !rcpt.Applied {
		_ = stopT()
		return a02DrillResult{}, fmt.Errorf("eventum trace lookup = (%+v, %v), want applied", rcpt, lerr)
	}
	settled, obDec, aerr := chT.ApplyLateReceipt(origOpID, rcpt, rx.Issuer(), true)
	if aerr != nil || obDec.Outcome != obligation.OutcomeTransition || settled.Status != ada.SlotApplied {
		_ = stopT()
		return a02DrillResult{}, fmt.Errorf("eventum ApplyLateReceipt = (%+v, %+v, %v)", settled, obDec, aerr)
	}
	counters.LateReceiptsSettled++
	addStep("late_receipt_settled_original_id", "applied", settled.OperationID, string(settled.Status), settled.ReceiptRef, "settled after revocation with zero duplicate send", 0)
	if err := stopT(); err != nil {
		return a02DrillResult{}, err
	}

	// 6. Run real eventum/reviewwatch.Reconciler against the same SQLiteStore and loopback ReviewPort.
	reconciler, err := reviewwatch.NewReconciler(reviewwatch.Config{Store: evStore, Port: cp})
	if err != nil {
		return a02DrillResult{}, err
	}
	recRep, err := reconciler.ReconcileScope(ctx, evnectere.ReviewScope{Namespace: namespace, SwarmID: sw.SwarmID, CallerPrincipal: principal})
	if err != nil {
		return a02DrillResult{}, err
	}
	counters.ReconcilerPasses++
	addStep("reconciler_verified", "ok", origOpID, string(settled.Status), settled.ReceiptRef, fmt.Sprintf("obligations=%d", len(recRep.Obligations)), 0)

	tRep := tel.Report()
	counters.Telemetry = &tRep
	counters.ReviewPortRepairs = int(cp.repairs.Load())
	counters.ReviewPortLookups = int(cp.lookups.Load())
	counters.ReviewPortSnapshots = int(cp.snapshots.Load())
	for _, id := range []string{sl1.OperationID, origOpID} {
		if dup := rx.Executions(id) - 1; dup > 0 {
			counters.DuplicateDispatches += dup
		}
	}

	return a02DrillResult{
		VetoMatrix: rows,
		Trace:      trace,
		Pins:       a02ReadTestedPins(),
		Proof: &a02AdapterProof{
			CommitmentHostWired:         true,
			ReceiverIssuer:              rx.Issuer(),
			ReceiverIssuers:             []string{rx.Issuer()},
			EventumSQLiteStore:          evStore != nil,
			EventumReconciler:           reconciler != nil,
			ReconcilerScopesRun:         1,
			ReconcilerSnapshotUsed:      recRep.SnapshotUsed,
			ReconcilerObligations:       len(recRep.Obligations),
			NectereOutboxStore:          false,
			NectereReviewHost:           host != nil,
			EndpointKind:                "loopback_http_127_0_0_1",
			LoopbackAuthenticated:       true,
			EphemeralBearerToken:        true,
			FakeTables:                  0,
			NewRawSQLInA02:              0,
			PublicInterfacesOnlyInA02:   true,
			IndependentTwoOperatorPilot: false,
			StoreTypes: []string{
				reflect.TypeOf(evStore).String(),
				reflect.TypeOf(reconciler).String(),
				reflect.TypeOf(host).String(),
				reflect.TypeOf(ch1).String(),
			},
		},
		Counters:        counters,
		MissingCounters: a02DefaultMissingCounters(),
	}, nil
}

func runNectereA02Drill(ctx context.Context, baseDir string) (a02DrillResult, error) {
	const (
		namespace = "catena-a02"
		principal = "ada-nectere-a02"
		maxAge    = 30 * time.Second
	)
	env, err := a02OpenDrillEnv(ctx, baseDir, "Ada A02 Nectere Drill", "nec", namespace, principal)
	if err != nil {
		return a02DrillResult{}, err
	}
	defer env.closeFn(ctx)
	host, slotAllow, slotTrace := env.host, env.slotAllow, env.slotTrace
	cp, badPort, offlinePort, stalePort, pinnedAt := env.cp, env.badPort, env.offlinePort, env.stalePort, env.pinnedAt
	sw := struct{ SwarmID string }{SwarmID: env.swarmID}

	outbox, err := turnloopapi.OpenOutboxStore(ctx, filepath.Join(baseDir, "outbox-a02.db"))
	if err != nil {
		return a02DrillResult{}, err
	}
	defer func() { _ = outbox.Close() }()

	mkPayload := func(proj evnectere.ReviewSlotProjection, ref string) adanectere.ActionPayload {
		return adanectere.ActionPayload{
			Namespace:          namespace,
			SwarmID:            sw.SwarmID,
			Subject:            &proj.Subject,
			Slot:               &proj.Slot,
			ExpectedEpoch:      proj.Epoch,
			ExpectedAssignment: proj.CurrentAssignment.AssignmentID,
			ReasonCode:         evnectere.RepairReasonConfirmedTerminalLoss,
			ReasonRef:          ref,
		}
	}
	targets := map[string]adanectere.ActionPayload{
		"cmt-nec-allow": mkPayload(slotAllow, "a02_nec_allow"),
		"cmt-nec-trace": mkPayload(slotTrace, "a02_nec_trace"),
	}
	resolve := func(_ context.Context, sl ada.OutboxSlot) (adanectere.ActionPayload, bool, error) {
		fr, ferr := adanectere.DecodeFollowupRequest(sl)
		if ferr != nil {
			return adanectere.ActionPayload{}, false, ferr
		}
		tp, ok := targets[fr.CommitmentID]
		return tp, ok, nil
	}

	freshAuth := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: outbox, Port: cp, RequireRepairCap: true})
	denyAuth := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: outbox, Port: badPort, RequireRepairCap: true})
	offlineAuth := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: outbox, Port: offlinePort, RequireRepairCap: true})
	staleClk := &a02FixedClock{now: pinnedAt.Add(maxAge)}
	staleAuth := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: outbox, Port: stalePort, Clock: staleClk, MaxAge: maxAge, RequireRepairCap: true})

	rx, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: outbox, ReviewPort: cp, Namespace: namespace, DefaultSwarmID: sw.SwarmID,
		CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolve, Authority: freshAuth,
	})
	if err != nil {
		return a02DrillResult{}, err
	}

	tel, err := ada.NewCommitmentTelemetryRecorder(a02EvidenceMode, "nectere-a02", ada.LegacyDecisionClassifierID, "ada.commitment.fari")
	if err != nil {
		return a02DrillResult{}, err
	}
	gate, err := newFinalizedGate()
	if err != nil {
		return a02DrillResult{}, err
	}
	counters := &a02Counters{}
	var rows []a02VetoRow
	mkEnv := func(id, opID, slotID string, size int64) adanectere.AuthorityEnvelope {
		return adanectere.AuthorityEnvelope{
			Namespace: namespace, Schema: adanectere.AuthorityEnvelopeSchemaV1,
			Principal: principal, Purpose: ada.PurposeFollowup, Generation: 1,
			SwarmID: sw.SwarmID, OperationID: opID, SlotID: slotID, Label: id, PayloadSize: size,
		}
	}

	// Row 1: Allow x Allow.
	scope1 := mater.Scope{Tenant: namespace, Application: "ada-a02-nec-r1", Subject: sw.SwarmID, Kind: mater.Obligation}
	st1, ch1, stop1, err := a02OpenHost(ctx, filepath.Join(baseDir, "st-r1"), scope1, rx, "ada-nectere", tel, nil)
	if err != nil {
		return a02DrillResult{}, err
	}
	inAllow := a02Intake("cmt-nec-allow", "nectere", 12, 100, 50, "due", kernel.SourceValid, true, false, "read-r1")
	key1, _, _, _ := ch1.BuildCommitmentRequest("a02", "req-nec-r1", inAllow)
	if _, _, err := ch1.Submit("a02", "req-nec-r1", inAllow); err != nil {
		_ = stop1()
		return a02DrillResult{}, err
	}
	if err := a02WaitCondition(ctx, "nec row1 slot", func() bool { return len(st1.Slots()) == 1 }); err != nil {
		_ = stop1()
		return a02DrillResult{}, err
	}
	sl1 := st1.Slots()[0]
	beforeRepairs := cp.repairs.Load()
	dec1, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch1, Gate: gate, Proof: mater.NewPurposeProof(scope1, ada.PurposeFollowup, sl1.InputDigest),
		Duty: adanectere.DutyCommitted, Envelope: mkEnv("row1", sl1.OperationID, slotAllow.Slot.SlotID, int64(len(sl1.Payload))),
		OperationID: sl1.OperationID, RequestKey: key1, Authority: freshAuth,
	})
	if err != nil || !dec1.Dispatched || dec1.Outcome != adanectere.VetoAllow {
		_ = stop1()
		return a02DrillResult{}, fmt.Errorf("nectere row1 allow x allow failed: dec=%+v err=%v", dec1, err)
	}
	a02RecordRow(counters, &rows, "row1_allow_x_allow", "nectere", dec1, int(cp.repairs.Load()-beforeRepairs))
	if err := stop1(); err != nil {
		return a02DrillResult{}, err
	}

	// Rows 2-4 + Row 5 subcases.
	scopeM := mater.Scope{Tenant: namespace, Application: "ada-a02-nec-matrix", Subject: sw.SwarmID, Kind: mater.Obligation}
	stM, chM, stopM, err := a02OpenHost(ctx, filepath.Join(baseDir, "st-matrix"), scopeM, rx, "ada-nectere", tel, nil)
	if err != nil {
		return a02DrillResult{}, err
	}
	inTrace := a02Intake("cmt-nec-trace", "nectere", 12, 100, 50, "due", kernel.SourceValid, true, false, "read-m")
	keyM, _, _, _ := chM.BuildCommitmentRequest("a02", "req-nec-m", inTrace)
	if _, _, err := chM.Submit("a02", "req-nec-m", inTrace); err != nil {
		_ = stopM()
		return a02DrillResult{}, err
	}
	if err := a02WaitCondition(ctx, "nec matrix slot", func() bool { return len(stM.Slots()) == 1 }); err != nil {
		_ = stopM()
		return a02DrillResult{}, err
	}
	slM := stM.Slots()[0]
	proofM := mater.NewPurposeProof(scopeM, ada.PurposeFollowup, slM.InputDigest)
	traceTarget := mkPayload(slotTrace, "a02_nec_trace")
	evalNow := pinnedAt.Add(maxAge)
	inRefuseDenied := a02Intake("cmt-nec-deny", "nectere", 12, 100, 50, "due", kernel.SourceValid, false, false, "read-d")
	inRefuseRevoked := a02Intake("cmt-nec-rev", "nectere", 12, 100, 50, "due", kernel.SourceValid, true, true, "read-rv")
	inMissing := a02Intake("cmt-nec-miss", "nectere", 12, 100, 50, "due", kernel.SourceMissing, true, false, "read-ms")

	type matrixCase struct {
		id     string
		req    adanectere.DispatchVetoRequest
		want   adanectere.VetoOutcome
		target *adanectere.ActionPayload
	}
	cases := []matrixCase{
		{
			id: "row2_refuse_x_allow", want: adanectere.VetoRefuse, target: &traceTarget,
			req: adanectere.DispatchVetoRequest{Host: chM, Duty: adanectere.DutyAdmission, Intake: &inRefuseDenied, Authority: freshAuth, Now: evalNow},
		},
		{
			id: "row3_allow_x_refuse", want: adanectere.VetoRefuse,
			req: adanectere.DispatchVetoRequest{Host: chM, Gate: gate, Proof: proofM, Duty: adanectere.DutyCommitted, OperationID: slM.OperationID, RequestKey: keyM, Authority: denyAuth, Now: evalNow},
		},
		{
			id: "row4_refuse_x_refuse", want: adanectere.VetoRefuse, target: &traceTarget,
			req: adanectere.DispatchVetoRequest{Host: chM, Duty: adanectere.DutyAdmission, Intake: &inRefuseRevoked, Authority: denyAuth, Now: evalNow},
		},
		{
			id: "row5a_ada_missing_x_allow_admission", want: adanectere.VetoAbstain, target: &traceTarget,
			req: adanectere.DispatchVetoRequest{Host: chM, Duty: adanectere.DutyAdmission, Intake: &inMissing, Authority: freshAuth, Now: evalNow},
		},
		{
			id: "row5b_ada_missing_x_refuse_committed", want: adanectere.VetoHold, target: &traceTarget,
			req: adanectere.DispatchVetoRequest{Host: chM, Gate: gate, Proof: proofM, Duty: adanectere.DutyCommitted, OperationID: "op-missing-slot", Authority: denyAuth, Now: evalNow},
		},
		{
			id: "row5c_ada_stale_boundary_x_allow_admission", want: adanectere.VetoAbstain, target: &traceTarget,
			req: adanectere.DispatchVetoRequest{Host: chM, Duty: adanectere.DutyAdmission, Intake: &inTrace, AdaExpiresAt: evalNow, Authority: freshAuth, Now: evalNow},
		},
		{
			id: "row5d_ada_stale_boundary_x_refuse_committed", want: adanectere.VetoHold,
			req: adanectere.DispatchVetoRequest{Host: chM, Gate: gate, Proof: proofM, Duty: adanectere.DutyCommitted, OperationID: slM.OperationID, RequestKey: keyM, AdaExpiresAt: evalNow, Authority: denyAuth, Now: evalNow},
		},
		{
			id: "row5e_runtime_missing_x_allow_committed", want: adanectere.VetoHold,
			req: adanectere.DispatchVetoRequest{Host: chM, Gate: gate, Proof: proofM, Duty: adanectere.DutyCommitted, OperationID: slM.OperationID, RequestKey: keyM, Authority: offlineAuth, Now: evalNow},
		},
		{
			id: "row5f_runtime_missing_x_refuse_admission", want: adanectere.VetoAbstain, target: &traceTarget,
			req: adanectere.DispatchVetoRequest{Host: chM, Duty: adanectere.DutyAdmission, Intake: &inRefuseDenied, Authority: offlineAuth, Now: evalNow},
		},
		{
			id: "row5g_runtime_stale_boundary_x_allow_in_flight", want: adanectere.VetoHold,
			req: adanectere.DispatchVetoRequest{Host: chM, Gate: gate, Proof: proofM, Duty: adanectere.DutyInFlight, OperationID: slM.OperationID, RequestKey: keyM, Authority: staleAuth, Now: evalNow},
		},
		{
			id: "row5h_runtime_stale_boundary_x_refuse_admission", want: adanectere.VetoAbstain, target: &traceTarget,
			req: adanectere.DispatchVetoRequest{Host: chM, Duty: adanectere.DutyAdmission, Intake: &inRefuseRevoked, Authority: staleAuth, Now: evalNow},
		},
	}
	for _, tc := range cases {
		tc.req.Envelope = mkEnv(tc.id, tc.req.OperationID, slotTrace.Slot.SlotID, 64)
		tc.req.ActionTarget = tc.target
		before := cp.repairs.Load()
		dec, derr := rx.DispatchWithVeto(ctx, tc.req)
		muts := int(cp.repairs.Load() - before)
		if derr != nil || dec.Outcome != tc.want || dec.Dispatched || muts != 0 {
			_ = stopM()
			return a02DrillResult{}, fmt.Errorf("nectere %s: dec=%+v muts=%d err=%v (want outcome=%s dispatched=false muts=0)", tc.id, dec, muts, derr, tc.want)
		}
		a02RecordRow(counters, &rows, tc.id, "nectere", dec, muts)
	}
	if err := stopM(); err != nil {
		return a02DrillResult{}, err
	}

	// Correction-to-receipt trace + late receipt under original ID + OutboxStore check.
	scopeT := mater.Scope{Tenant: namespace, Application: "ada-a02-nec-trace", Subject: sw.SwarmID, Kind: mater.Obligation}
	stT, err := ada.OpenDurableStore(filepath.Join(baseDir, "st-trace"), scopeT, 100)
	if err != nil {
		return a02DrillResult{}, err
	}
	crashSettle := errors.New("a02: interrupted after send before settle")
	chT, err := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: stT, Manifest: ada.DefaultCommitmentManifest(scopeT, "v1", nil),
		Receiver: rx, ExpectedIssuer: "ada-nectere", SlotCeiling: 50, Telemetry: tel,
		Faults: &ada.ObligationFaults{
			AfterSendBeforeSettle: func(string, ada.DeliveryReceipt) error { return crashSettle },
		},
	})
	if err != nil {
		return a02DrillResult{}, err
	}
	stopT, _ := a02StartHost(ctx, chT)
	var trace []a02TraceStep
	addStep := func(step, outcome, opID, status, rcptRef, detail string, muts int) {
		trace = append(trace, a02TraceStep{
			Seq: len(trace) + 1, Adapter: "nectere", Step: step, Outcome: outcome,
			OperationID: opID, SlotStatus: status, ReceiptRef: rcptRef, Issuer: rx.Issuer(),
			Mutations: muts, Detail: detail,
		})
	}

	inMissT := a02Intake("cmt-nec-trace", "nectere", 12, 100, 50, "unknown", kernel.SourceMissing, true, false, "read-t0")
	keyMiss, _, _, _ := chT.BuildCommitmentRequest("a02", "req-nec-t0", inMissT)
	if _, _, err := chT.Submit("a02", "req-nec-t0", inMissT); err != nil {
		_ = stopT()
		return a02DrillResult{}, err
	}
	if err := a02WaitCondition(ctx, "nec trace abstain", func() bool {
		d, ok := chT.LookupDecision(keyMiss)
		return ok && d.Assignment != nil && d.Assignment.Disposition == ada.DispositionAbstain
	}); err != nil {
		_ = stopT()
		return a02DrillResult{}, err
	}
	addStep("initial_missing_abstain", "abstain", "", "", "", "missing observation produced 0 slots", 0)

	inCorr := a02Intake("cmt-nec-trace", "nectere", 12, 100, 50, "due", kernel.SourceValid, true, false, "read-t1")
	inCorr.FollowUp = true
	keyCorr, _, _, _ := chT.BuildCommitmentRequest("a02", "req-nec-t1", inCorr)
	if _, _, err := chT.Submit("a02", "req-nec-t1", inCorr); err != nil {
		_ = stopT()
		return a02DrillResult{}, err
	}
	if err := a02WaitCondition(ctx, "nec trace corrected slot", func() bool { return len(stT.Slots()) == 1 }); err != nil {
		_ = stopT()
		return a02DrillResult{}, err
	}
	slT := stT.Slots()[0]
	origOpID := slT.OperationID
	addStep("evidence_corrected_admitted", "followup", origOpID, string(slT.Status), "", "corrected observation emitted single slot", 0)

	beforeTrace := cp.repairs.Load()
	_, derr := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chT, Gate: gate, Proof: mater.NewPurposeProof(scopeT, ada.PurposeFollowup, slT.InputDigest),
		Duty: adanectere.DutyCommitted, Envelope: mkEnv("trace", origOpID, slotTrace.Slot.SlotID, int64(len(slT.Payload))),
		OperationID: origOpID, RequestKey: keyCorr, Authority: freshAuth,
	})
	if !errors.Is(derr, crashSettle) {
		_ = stopT()
		return a02DrillResult{}, fmt.Errorf("nectere trace dispatch err=%v, want crashSettle", derr)
	}
	traceMuts := int(cp.repairs.Load() - beforeTrace)
	curT, _ := chT.LookupSlot(origOpID)
	addStep("dispatched_interrupted_before_settle", "interrupted", origOpID, string(curT.Status), "", "AfterSendBeforeSettle fault after real repair", traceMuts)

	revManifest := ada.DefaultCommitmentManifest(scopeT, "v2-revoked", []string{"plan", "reconcile"})
	if err := chT.UpdateProfile(revManifest); err != nil {
		_ = stopT()
		return a02DrillResult{}, err
	}
	postRevAda := adanectere.AssessAdaAdmission(chT, &inCorr, time.Now().UTC(), time.Time{})
	if postRevAda.Verdict != adanectere.VerdictRefuse {
		_ = stopT()
		return a02DrillResult{}, fmt.Errorf("nectere post-revoke admission = %+v, want refuse", postRevAda)
	}
	addStep("post_dispatch_policy_revoked", "refuse", origOpID, string(curT.Status), "", postRevAda.Reason, 0)

	_, rcpt, lerr := rx.Lookup(ctx, origOpID)
	if lerr != nil || !rcpt.Applied {
		_ = stopT()
		return a02DrillResult{}, fmt.Errorf("nectere trace lookup = (%+v, %v), want applied", rcpt, lerr)
	}
	settled, obDec, aerr := chT.ApplyLateReceipt(origOpID, rcpt, rx.Issuer(), true)
	if aerr != nil || obDec.Outcome != obligation.OutcomeTransition || settled.Status != ada.SlotApplied {
		_ = stopT()
		return a02DrillResult{}, fmt.Errorf("nectere ApplyLateReceipt = (%+v, %+v, %v)", settled, obDec, aerr)
	}
	counters.LateReceiptsSettled++
	addStep("late_receipt_settled_original_id", "applied", settled.OperationID, string(settled.Status), settled.ReceiptRef, "settled after revocation with zero duplicate send", 0)
	if err := stopT(); err != nil {
		return a02DrillResult{}, err
	}

	act, found, err := outbox.LookupAction(ctx, adanectere.DecisionIDForOperation(origOpID), origOpID)
	if err != nil || !found || act.Status != turnloopapi.OutboxApplied {
		return a02DrillResult{}, fmt.Errorf("nectere outbox verify = (%+v, found=%v, err=%v)", act, found, err)
	}
	addStep("outbox_verified", "ok", origOpID, string(settled.Status), settled.ReceiptRef, "decision="+act.DecisionID, 0)

	tRep := tel.Report()
	counters.Telemetry = &tRep
	counters.ReviewPortRepairs = int(cp.repairs.Load())
	counters.ReviewPortLookups = int(cp.lookups.Load())
	counters.ReviewPortSnapshots = int(cp.snapshots.Load())
	for _, id := range []string{sl1.OperationID, origOpID} {
		if dup := rx.Executions(id) - 1; dup > 0 {
			counters.DuplicateDispatches += dup
		}
	}

	return a02DrillResult{
		VetoMatrix: rows,
		Trace:      trace,
		Pins:       a02ReadTestedPins(),
		Proof: &a02AdapterProof{
			CommitmentHostWired:         true,
			ReceiverIssuer:              rx.Issuer(),
			ReceiverIssuers:             []string{rx.Issuer()},
			EventumSQLiteStore:          false,
			EventumReconciler:           false,
			NectereOutboxStore:          outbox != nil,
			NectereReviewHost:           host != nil,
			EndpointKind:                "loopback_http_127_0_0_1",
			LoopbackAuthenticated:       true,
			EphemeralBearerToken:        true,
			FakeTables:                  0,
			NewRawSQLInA02:              0,
			PublicInterfacesOnlyInA02:   true,
			IndependentTwoOperatorPilot: false,
			StoreTypes: []string{
				reflect.TypeOf(outbox).String(),
				reflect.TypeOf(host).String(),
				reflect.TypeOf(ch1).String(),
			},
		},
		Counters:        counters,
		MissingCounters: a02DefaultMissingCounters(),
	}, nil
}

func mergeA02AdapterReports(ev, nec adapterReport) (matrix []a02VetoRow, trace []a02TraceStep, proof *a02AdapterProof, counters *a02Counters) {
	matrix = append(matrix, ev.VetoMatrix...)
	matrix = append(matrix, nec.VetoMatrix...)
	trace = append(trace, ev.CorrectionToReceiptTrace...)
	for _, st := range nec.CorrectionToReceiptTrace {
		st.Seq = len(trace) + 1
		trace = append(trace, st)
	}
	storeSet := map[string]struct{}{}
	var storeTypes []string
	addTypes := func(ts []string) {
		for _, t := range ts {
			if _, ok := storeSet[t]; !ok {
				storeSet[t] = struct{}{}
				storeTypes = append(storeTypes, t)
			}
		}
	}
	proof = &a02AdapterProof{
		EndpointKind:                "loopback_http_127_0_0_1",
		FakeTables:                  0,
		NewRawSQLInA02:              0,
		IndependentTwoOperatorPilot: false,
	}
	if ev.AdapterProof != nil && nec.AdapterProof != nil {
		proof.CommitmentHostWired = ev.AdapterProof.CommitmentHostWired && nec.AdapterProof.CommitmentHostWired
		proof.ReceiverIssuers = []string{ev.AdapterProof.ReceiverIssuer, nec.AdapterProof.ReceiverIssuer}
		proof.EventumSQLiteStore = ev.AdapterProof.EventumSQLiteStore
		proof.EventumReconciler = ev.AdapterProof.EventumReconciler
		proof.ReconcilerScopesRun = ev.AdapterProof.ReconcilerScopesRun
		proof.ReconcilerSnapshotUsed = ev.AdapterProof.ReconcilerSnapshotUsed
		proof.ReconcilerObligations = ev.AdapterProof.ReconcilerObligations
		proof.NectereOutboxStore = nec.AdapterProof.NectereOutboxStore
		proof.NectereReviewHost = ev.AdapterProof.NectereReviewHost && nec.AdapterProof.NectereReviewHost
		proof.LoopbackAuthenticated = ev.AdapterProof.LoopbackAuthenticated && nec.AdapterProof.LoopbackAuthenticated
		proof.EphemeralBearerToken = ev.AdapterProof.EphemeralBearerToken && nec.AdapterProof.EphemeralBearerToken
		proof.FakeTables = ev.AdapterProof.FakeTables + nec.AdapterProof.FakeTables
		proof.NewRawSQLInA02 = ev.AdapterProof.NewRawSQLInA02 + nec.AdapterProof.NewRawSQLInA02
		proof.PublicInterfacesOnlyInA02 = ev.AdapterProof.PublicInterfacesOnlyInA02 && nec.AdapterProof.PublicInterfacesOnlyInA02
		proof.IndependentTwoOperatorPilot = ev.AdapterProof.IndependentTwoOperatorPilot || nec.AdapterProof.IndependentTwoOperatorPilot
		addTypes(ev.AdapterProof.StoreTypes)
		addTypes(nec.AdapterProof.StoreTypes)
		sort.Strings(storeTypes)
		proof.StoreTypes = storeTypes
	}
	counters = &a02Counters{}
	for _, c := range []*a02Counters{ev.Counters, nec.Counters} {
		if c == nil {
			continue
		}
		counters.VetoRowsEvaluated += c.VetoRowsEvaluated
		counters.AllowCount += c.AllowCount
		counters.RefuseCount += c.RefuseCount
		counters.HoldCount += c.HoldCount
		counters.AbstainCount += c.AbstainCount
		counters.DispatchedCount += c.DispatchedCount
		counters.DuplicateDispatches += c.DuplicateDispatches
		counters.LateReceiptsSettled += c.LateReceiptsSettled
		counters.ReconcilerPasses += c.ReconcilerPasses
		counters.ReviewPortRepairs += c.ReviewPortRepairs
		counters.ReviewPortLookups += c.ReviewPortLookups
		counters.ReviewPortSnapshots += c.ReviewPortSnapshots
	}
	return matrix, trace, proof, counters
}

var a02RequiredRowIDs = []string{
	"row1_allow_x_allow", "row2_refuse_x_allow", "row3_allow_x_refuse", "row4_refuse_x_refuse",
	"row5a_ada_missing_x_allow_admission", "row5b_ada_missing_x_refuse_committed",
	"row5c_ada_stale_boundary_x_allow_admission", "row5d_ada_stale_boundary_x_refuse_committed",
	"row5e_runtime_missing_x_allow_committed", "row5f_runtime_missing_x_refuse_admission",
	"row5g_runtime_stale_boundary_x_allow_in_flight", "row5h_runtime_stale_boundary_x_refuse_admission",
}

func a02CheckNoAuthMarkers(raw []byte) error {
	lower := make([]byte, len(raw))
	for i, c := range raw {
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		lower[i] = c
	}
	for _, m := range [][]byte{[]byte("authorization:"), []byte("authorization=")} {
		if bytes.Contains(lower, m) {
			return fmt.Errorf("a02 output contains forbidden secret marker %q", string(m))
		}
	}
	const redacted = "[redacted]"
	for i := 0; i < len(lower); i++ {
		if (i > 0 && lower[i-1] >= 'a' && lower[i-1] <= 'z') || !bytes.HasPrefix(lower[i:], []byte("bearer")) {
			continue
		}
		j := i + len("bearer")
		if j < len(lower) && lower[j] == '\\' && j+1 < len(lower) && lower[j+1] == '"' {
			return errors.New("a02 output contains unredacted bearer marker")
		}
		if j >= len(lower) || (lower[j] != ' ' && lower[j] != ':' && lower[j] != '=' && lower[j] != '\'') {
			continue
		}
		for j < len(lower) && (lower[j] == ' ' || lower[j] == ':' || lower[j] == '=') {
			j++
		}
		if !bytes.HasPrefix(lower[j:], []byte(redacted)) {
			return errors.New("a02 output contains unredacted bearer marker")
		}
		if end := j + len(redacted); end < len(lower) && !bytes.ContainsRune([]byte(" \"',;\\)"), rune(lower[end])) {
			return errors.New("a02 output contains unredacted bearer marker")
		}
	}
	return nil
}

func validateA02AdaptersOutput(raw []byte) error {
	for _, forbidden := range []string{"/usr/local/", "/home/", "/tmp/", "/Users/", "/var/folders/", "127.0.0.1:"} {
		if bytes.Contains(raw, []byte(forbidden)) {
			return fmt.Errorf("a02 output contains forbidden path or endpoint marker %q", forbidden)
		}
	}
	if err := a02CheckNoAuthMarkers(raw); err != nil {
		return err
	}
	var doc struct {
		Mode                     string           `json:"mode"`
		EvidenceMode             string           `json:"evidenceMode"`
		Status                   string           `json:"status"`
		Eventum                  adapterReport    `json:"eventum"`
		Nectere                  adapterReport    `json:"nectere"`
		VetoMatrix               []a02VetoRow     `json:"vetoMatrix"`
		CorrectionToReceiptTrace []a02TraceStep   `json:"correctionToReceiptTrace"`
		TestedPins               *a02TestedPins   `json:"testedPins"`
		AdapterProof             *a02AdapterProof `json:"adapterProof"`
		Counters                 *a02Counters     `json:"counters"`
		MissingCounters          []string         `json:"missingCounters"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("decode a02 adapters JSON: %w", err)
	}
	if doc.Mode != "adapters" || doc.Status != "ok" || doc.EvidenceMode != a02EvidenceMode {
		return fmt.Errorf("invalid top-level mode=%q evidenceMode=%q status=%q", doc.Mode, doc.EvidenceMode, doc.Status)
	}
	for _, rep := range []struct {
		name   string
		issuer string
		r      adapterReport
	}{
		{"eventum", "ada-eventum", doc.Eventum},
		{"nectere", "ada-nectere", doc.Nectere},
	} {
		if err := validateA02SingleReport(rep.name, rep.issuer, rep.r); err != nil {
			return err
		}
	}
	if doc.TestedPins == nil || doc.TestedPins.GoVersion == "" || len(doc.TestedPins.Modules) == 0 {
		return errors.New("top-level testedPins incomplete")
	}
	modSeen := map[string]bool{}
	for _, m := range doc.TestedPins.Modules {
		modSeen[m.Path] = true
	}
	for _, reqMod := range []string{"github.com/WillBeebe/mater", "github.com/WillBeebe/eventum", "github.com/WillBeebe/nectere/v2"} {
		if !modSeen[reqMod] {
			return fmt.Errorf("testedPins missing required module %q", reqMod)
		}
	}
	if doc.AdapterProof == nil || !doc.AdapterProof.CommitmentHostWired ||
		!doc.AdapterProof.EventumSQLiteStore || !doc.AdapterProof.EventumReconciler ||
		doc.AdapterProof.ReconcilerScopesRun < 1 || !doc.AdapterProof.NectereOutboxStore ||
		!doc.AdapterProof.NectereReviewHost || !doc.AdapterProof.LoopbackAuthenticated ||
		!doc.AdapterProof.EphemeralBearerToken || !doc.AdapterProof.PublicInterfacesOnlyInA02 ||
		doc.AdapterProof.EndpointKind != "loopback_http_127_0_0_1" ||
		doc.AdapterProof.FakeTables != 0 || doc.AdapterProof.NewRawSQLInA02 != 0 ||
		doc.AdapterProof.IndependentTwoOperatorPilot {
		return fmt.Errorf("top-level adapterProof failed validation: %+v", doc.AdapterProof)
	}
	if doc.Counters == nil || doc.Counters.VetoRowsEvaluated != len(doc.VetoMatrix) ||
		doc.Counters.DuplicateDispatches != 0 || doc.Counters.LateReceiptsSettled < 2 ||
		doc.Counters.WallClockPairedLatencyNs != nil || doc.Counters.CrossHostPartitionRTTNs != nil ||
		doc.Counters.PeakRSSBytes != nil {
		return fmt.Errorf("top-level counters failed validation: %+v", doc.Counters)
	}
	return validateA02MissingCounters(doc.MissingCounters)
}

func validateA02SingleReport(name, issuer string, r adapterReport) error {
	if r.Adapter != name || r.Status != "ok" || r.Mode != a02EvidenceMode ||
		r.DuplicateExecutions != 0 || r.BudgetHeld != 0 || !r.RebuildParity || r.SlotsApplied < 2 {
		return fmt.Errorf("%s adapterReport core fields invalid: %+v", name, r)
	}
	if r.AdapterProof == nil || r.AdapterProof.ReceiverIssuer != issuer ||
		!r.AdapterProof.CommitmentHostWired || !r.AdapterProof.LoopbackAuthenticated ||
		r.AdapterProof.FakeTables != 0 || r.AdapterProof.NewRawSQLInA02 != 0 ||
		r.AdapterProof.IndependentTwoOperatorPilot {
		return fmt.Errorf("%s adapterProof invalid: %+v", name, r.AdapterProof)
	}
	if r.Counters == nil || r.Counters.Telemetry == nil || r.Counters.Telemetry.Mode != a02EvidenceMode ||
		r.Counters.Telemetry.LegacyClassifier == "" || r.Counters.Telemetry.LegacyClassifier == r.Counters.Telemetry.CandidateClassifier ||
		r.Counters.DuplicateDispatches != 0 || r.Counters.LateReceiptsSettled < 1 ||
		r.Counters.VetoRowsEvaluated != len(r.VetoMatrix) ||
		r.Counters.WallClockPairedLatencyNs != nil || r.Counters.CrossHostPartitionRTTNs != nil || r.Counters.PeakRSSBytes != nil {
		return fmt.Errorf("%s counters invalid: %+v", name, r.Counters)
	}
	byID := make(map[string]a02VetoRow, len(r.VetoMatrix))
	for _, row := range r.VetoMatrix {
		if _, dup := byID[row.ID]; dup {
			return fmt.Errorf("%s duplicate veto row %q", name, row.ID)
		}
		byID[row.ID] = row
		if err := validateA02VetoRow(name, row); err != nil {
			return err
		}
	}
	for _, reqID := range a02RequiredRowIDs {
		if _, ok := byID[reqID]; !ok {
			return fmt.Errorf("%s missing required veto row %q", name, reqID)
		}
	}
	return validateA02TraceAndMissing(name, r.CorrectionToReceiptTrace, r.MissingCounters)
}

func validateA02VetoRow(adapter string, row a02VetoRow) error {
	switch row.Row {
	case adaeventum.VetoRowAllowAllow:
		if row.Outcome != "allow" || !row.Dispatched || row.Mutations != 1 {
			return fmt.Errorf("%s/%s: allow_x_allow must dispatch once with 1 mutation (got %+v)", adapter, row.ID, row)
		}
	case adaeventum.VetoRowRefuseAllow:
		if row.Outcome != "refuse" || row.Dispatched || row.Mutations != 0 || strings.TrimSpace(row.AdaReason) == "" {
			return fmt.Errorf("%s/%s: refuse_x_allow must refuse with 0 mutations and adaReason (got %+v)", adapter, row.ID, row)
		}
	case adaeventum.VetoRowAllowRefuse:
		if row.Outcome != "refuse" || row.Dispatched || row.Mutations != 0 || strings.TrimSpace(row.RuntimeReason) == "" {
			return fmt.Errorf("%s/%s: allow_x_refuse must refuse with 0 mutations and runtimeReason (got %+v)", adapter, row.ID, row)
		}
	case adaeventum.VetoRowRefuseRefuse:
		if row.Outcome != "refuse" || row.Dispatched || row.Mutations != 0 ||
			strings.TrimSpace(row.AdaReason) == "" || strings.TrimSpace(row.RuntimeReason) == "" ||
			len(row.RetainedReasons) < 2 {
			return fmt.Errorf("%s/%s: refuse_x_refuse must retain both reasons with 0 mutations (got %+v)", adapter, row.ID, row)
		}
	case adaeventum.VetoRowMissingOrStaleByAny:
		if row.Dispatched || row.Mutations != 0 {
			return fmt.Errorf("%s/%s: missing/stale must not dispatch or mutate (got %+v)", adapter, row.ID, row)
		}
		switch row.Duty {
		case string(adaeventum.DutyAdmission):
			if row.Outcome != "abstain" {
				return fmt.Errorf("%s/%s: admission missing/stale must abstain (got %+v)", adapter, row.ID, row)
			}
		case string(adaeventum.DutyCommitted), string(adaeventum.DutyInFlight):
			if row.Outcome != "hold" || !row.KeepReservation {
				return fmt.Errorf("%s/%s: committed/in-flight missing/stale must hold reservation (got %+v)", adapter, row.ID, row)
			}
		default:
			return fmt.Errorf("%s/%s: unknown duty %q on missing/stale row", adapter, row.ID, row.Duty)
		}
	default:
		return fmt.Errorf("%s/%s: unknown veto row %q", adapter, row.ID, row.Row)
	}
	return nil
}

func validateA02TraceAndMissing(adapter string, trace []a02TraceStep, missing []string) error {
	if len(trace) < 5 {
		return fmt.Errorf("%s correctionToReceiptTrace too short (%d)", adapter, len(trace))
	}
	var (
		prevSeq int
		origOp  string
		steps   = map[string]a02TraceStep{}
	)
	for _, st := range trace {
		if st.Seq <= prevSeq {
			return fmt.Errorf("%s trace seq not strictly increasing at %d", adapter, st.Seq)
		}
		prevSeq = st.Seq
		steps[st.Step] = st
		if st.OperationID != "" {
			if origOp == "" {
				origOp = st.OperationID
			} else if st.OperationID != origOp {
				return fmt.Errorf("%s trace operationId changed from %q to %q at step %s", adapter, origOp, st.OperationID, st.Step)
			}
		}
	}
	if origOp == "" {
		return fmt.Errorf("%s trace missing operationId", adapter)
	}
	for _, req := range []string{
		"initial_missing_abstain", "evidence_corrected_admitted", "dispatched_interrupted_before_settle",
		"post_dispatch_policy_revoked", "late_receipt_settled_original_id",
	} {
		if _, ok := steps[req]; !ok {
			return fmt.Errorf("%s trace missing step %q", adapter, req)
		}
	}
	settled := steps["late_receipt_settled_original_id"]
	if settled.Outcome != "applied" || settled.OperationID != origOp || settled.ReceiptRef == "" {
		return fmt.Errorf("%s trace final settlement invalid: %+v", adapter, settled)
	}
	return validateA02MissingCounters(missing)
}

func validateA02MissingCounters(missing []string) error {
	if len(missing) == 0 {
		return errors.New("missingCounters must be non-empty")
	}
	seen := map[string]bool{}
	for _, m := range missing {
		seen[m] = true
	}
	for _, req := range []string{
		"wall_clock_paired_latency_ns", "cross_host_network_partition_rtt_ns", "independent_two_operator_pilot_checks",
	} {
		if !seen[req] {
			return fmt.Errorf("missingCounters lacks required entry %q", req)
		}
	}
	return nil
}
