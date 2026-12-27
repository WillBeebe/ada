package ada

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/mater/obligation"
	"github.com/WillBeebe/mater/projection"
)

// CommitmentIntake is the bounded, versioned intake snapshot submitted to CommitmentHost.
type CommitmentIntake struct {
	Commitment        PendingCommitment   `json:"commitment"`
	Observation       DueObservation      `json:"observation"`
	Budget            BudgetState         `json:"budget"`
	Permission        OperatorPermission  `json:"permission"`
	FollowUp          bool                `json:"followUp,omitempty"`
	CommitmentStatus  kernel.SourceStatus `json:"commitmentStatus,omitempty"`
	ObservationStatus kernel.SourceStatus `json:"observationStatus,omitempty"`
	BudgetStatus      kernel.SourceStatus `json:"budgetStatus,omitempty"`
	PermissionStatus  kernel.SourceStatus `json:"permissionStatus,omitempty"`
	SourceRevisions   map[string]uint64   `json:"sourceRevisions,omitempty"`
	Conversation      string              `json:"conversation,omitempty"`
}

// CommitmentTraceRecord is a deterministic, payload-free semantic trace record
// for one committed commitment-graph pass.
type CommitmentTraceRecord struct {
	Seq              int      `json:"seq"`
	Trigger          string   `json:"trigger"`
	Version          string   `json:"version"`
	PlanDigest       string   `json:"planDigest"`
	ProfileDigest    string   `json:"profileDigest"`
	Affected         []string `json:"affected"`
	Outcome          string   `json:"outcome"`
	Disposition      string   `json:"disposition"`
	Reason           string   `json:"reason"`
	ProjectionDigest string   `json:"projectionDigest,omitempty"`
	DecisionDigest   string   `json:"decisionDigest,omitempty"`
	SlotNames        []string `json:"slotNames,omitempty"`
	OperationIDs     []string `json:"operationIds,omitempty"`
}

type persistedSourceEntry struct {
	ID            string              `json:"id"`
	Revision      uint64              `json:"revision"`
	LineageDigest string              `json:"lineageDigest"`
	Schema        string              `json:"schema"`
	Status        kernel.SourceStatus `json:"status"`
	ContentDigest string              `json:"contentDigest,omitempty"`
}

type persistedCachedView struct {
	NodeID         string                 `json:"nodeId"`
	Schema         string                 `json:"schema"`
	Outcome        kernel.Outcome         `json:"outcome"`
	Reason         string                 `json:"reason"`
	ValueJSON      string                 `json:"valueJson,omitempty"`
	ContentDigest  string                 `json:"contentDigest,omitempty"`
	ProducerPolicy string                 `json:"producerPolicy"`
	PlanDigest     string                 `json:"planDigest"`
	ProfileDigest  string                 `json:"profileDigest"`
	Support        []kernel.SourceSupport `json:"support"`
}

type persistedCommitmentState struct {
	PlanDigest             string                  `json:"planDigest,omitempty"`
	ProfileDigest          string                  `json:"profileDigest,omitempty"`
	Engine                 CommitmentEngine        `json:"engine,omitempty"`
	PriorSources           []persistedSourceEntry  `json:"priorSources,omitempty"`
	CachedDueView          *persistedCachedView    `json:"cachedDueView,omitempty"`
	LatestProjection       *CommitmentProjection   `json:"latestProjection,omitempty"`
	LatestProjectionDigest string                  `json:"latestProjectionDigest,omitempty"`
	CommittedTrace         []CommitmentTraceRecord `json:"committedTrace,omitempty"`
}

// CommitmentConfig configures a runnable Ada CommitmentHost backed by the
// existing DurableStore, Receiver, and ObligationFaults.
type CommitmentConfig struct {
	Store          *DurableStore
	Manifest       mater.ProfileManifest
	Receiver       Receiver
	ExpectedIssuer string
	Engine         CommitmentEngine
	Pins           CommitmentPolicyPins
	SlotCeiling    int64
	ModelVersion   string
	WorkerFamily   string
	WitnessFamily  string
	AdmittedRights []string
	MaxUnconsumed  int
	Limits         mater.Limits
	GraphLimits    graph.Limits
	PassLimits     kernel.PassLimits
	Options        mater.Options
	Faults         *ObligationFaults
	Shadow         *effect.ShadowRecorder
	HostClassifier func(effect.Lookup, effect.Replay) effect.Disposition
	Telemetry      *CommitmentTelemetryRecorder
	ShadowOnly     bool
	OnEval         func(reducer string)
}

type pendingCommitmentPass struct {
	rec           IntakeRecord
	intake        CommitmentIntake
	taskGen       uint64
	cursorBefore  int
	sources       []kernel.SourceEntry
	priorState    persistedCommitmentState
	requestSource string
	followUp      bool
}

// CommitmentHost runs Ada's Mater kernel commitment graph (bound via Fari 5 or
// independent Go) over DurableStore's Intake, ReadPendingBatch,
// CommitDecisionAndSlots, and MarkSlotSending primitives.
type CommitmentHost struct {
	mater.Ada
	store          *DurableStore
	receiver       Receiver
	expectedIssuer string
	engine         CommitmentEngine
	pins           CommitmentPolicyPins
	slotCeiling    int64
	includeSlots   bool
	plan           *graph.Plan
	profile        kernel.Profile
	program        *kernel.Program
	faults         *ObligationFaults
	shadow         *effect.ShadowRecorder
	hostClassifier func(effect.Lookup, effect.Replay) effect.Disposition
	telemetry      *CommitmentTelemetryRecorder
	shadowOnly     bool
	maxUnconsumed  int
	modelVersion   string
	workerFamily   string
	witnessFamily  string

	mu                     sync.Mutex
	manifest               mater.ProfileManifest
	activeGrants           []string
	activeOwner            mater.Owner
	hasOwner               bool
	pending                map[string]pendingCommitmentPass
	latestProjection       *CommitmentProjection
	latestProjectionDigest string
	projectionsByPin       map[string]CommitmentProjection
	nextSubID              uint64
	projSubs               map[uint64]*View[CommitmentProjection]
	lastReconcile          []ReconcileOutcome
}

type issuedReceiver interface {
	Issuer() string
}

type commitmentAdapter struct {
	parent *CommitmentHost
}

// NewCommitmentHost validates configuration, compiles and binds the commitment
// graph program (Fari 5 by default), rehydrates persisted commitment state from
// Store, and binds (*kernel.Program).Decide via mater.NewWithReducer.
func NewCommitmentHost(cfg CommitmentConfig) (*CommitmentHost, error) {
	if cfg.Store == nil {
		return nil, errors.New("ada: DurableStore is required")
	}
	if err := mater.ValidateManifest(cfg.Manifest); err != nil {
		return nil, err
	}
	if storeScope := cfg.Store.Scope(); storeScope != cfg.Manifest.Scope {
		return nil, fmt.Errorf("%w: store=%+v manifest=%+v", ErrScopeMismatch, storeScope, cfg.Manifest.Scope)
	}
	if cfg.Manifest.Scope.Kind != mater.Obligation {
		return nil, errors.New("ada: CommitmentHost requires mater.Obligation scope")
	}
	if err := ValidateIndependentRecoveryClassifier(cfg.HostClassifier); err != nil {
		return nil, err
	}
	if cfg.WorkerFamily != "" || cfg.WitnessFamily != "" {
		if err := mater.CheckWitnessSeparation(cfg.WorkerFamily, cfg.WitnessFamily); err != nil {
			return nil, err
		}
	}
	if cfg.MaxUnconsumed < 0 {
		return nil, errors.New("ada: MaxUnconsumed cannot be negative")
	}
	engine := cfg.Engine
	if engine == "" {
		engine = CommitmentEngineFari
	}
	pins := cfg.Pins
	if pins == (CommitmentPolicyPins{}) {
		pins = DefaultCommitmentFariPins()
	}
	if err := pins.Validate(); err != nil {
		return nil, err
	}
	admitted := cfg.AdmittedRights
	if admitted == nil {
		admitted = cfg.Manifest.AllowedRights
	}
	narrowed := mater.NarrowGrant(admitted, cfg.Manifest.AllowedRights)
	includeSlots := slices.Contains(narrowed, CapabilityFollowup) && slices.Contains(cfg.Manifest.AllowedRights, CapabilityFollowup)

	slotCeiling := cfg.SlotCeiling
	if slotCeiling == 0 {
		slotCeiling = cfg.Store.Budget().Total()
	}
	if slotCeiling < 0 {
		return nil, mater.ErrInvalidBudget
	}
	if includeSlots && slotCeiling == 0 {
		includeSlots = false
	}

	limits := cfg.Limits
	if limits == (mater.Limits{}) {
		limits = cfg.Manifest.Limits
	}
	graphLimits := cfg.GraphLimits
	if graphLimits == (graph.Limits{}) {
		graphLimits = graph.DefaultLimits()
	}
	passLimits := cfg.PassLimits
	if passLimits == (kernel.PassLimits{}) {
		passLimits = DefaultCommitmentPassLimits(slotCeiling, includeSlots)
	}
	modelVersion := strings.TrimSpace(cfg.ModelVersion)
	if modelVersion == "" {
		modelVersion = fmt.Sprintf("commitment-%s/v1", engine)
	}
	if fr, ok := cfg.Receiver.(*FileReceiver); ok && fr == nil {
		return nil, errors.New("ada: typed-nil FileReceiver")
	}
	issuer := strings.TrimSpace(cfg.ExpectedIssuer)
	if cfg.ExpectedIssuer != "" && (issuer == "" || issuer != cfg.ExpectedIssuer) {
		return nil, fmt.Errorf("%w: expected issuer is blank or has surrounding whitespace", obligation.ErrReceiptInvalid)
	}
	if ir, ok := cfg.Receiver.(issuedReceiver); ok {
		actual := ir.Issuer()
		if strings.TrimSpace(actual) == "" || strings.TrimSpace(actual) != actual {
			return nil, fmt.Errorf("%w: receiver issuer is empty or invalid", obligation.ErrReceiptInvalid)
		}
		if issuer != "" && actual != issuer {
			return nil, fmt.Errorf("%w: receiver issuer=%q expected=%q", obligation.ErrReceiptInvalid, actual, issuer)
		}
		issuer = actual
	} else if issuer == "" {
		issuer = "local-receiver"
	}

	plan, prof, prog, err := BindCommitmentProgram(engine, cfg.Manifest, pins, slotCeiling, includeSlots, graphLimits, passLimits, cfg.OnEval)
	if err != nil {
		return nil, err
	}

	ch := &CommitmentHost{
		store:            cfg.Store,
		receiver:         cfg.Receiver,
		expectedIssuer:   issuer,
		engine:           engine,
		pins:             pins,
		slotCeiling:      slotCeiling,
		includeSlots:     includeSlots,
		plan:             plan,
		profile:          prof,
		program:          prog,
		faults:           cfg.Faults,
		shadow:           cfg.Shadow,
		hostClassifier:   cfg.HostClassifier,
		telemetry:        cfg.Telemetry,
		shadowOnly:       cfg.ShadowOnly,
		maxUnconsumed:    cfg.MaxUnconsumed,
		modelVersion:     modelVersion,
		workerFamily:     cfg.WorkerFamily,
		witnessFamily:    cfg.WitnessFamily,
		manifest:         cfg.Manifest,
		activeGrants:     narrowed,
		pending:          make(map[string]pendingCommitmentPass),
		projectionsByPin: make(map[string]CommitmentProjection),
		projSubs:         make(map[uint64]*View[CommitmentProjection]),
	}
	if ps, err := loadPersistedCommitmentState(cfg.Store); err != nil {
		return nil, err
	} else if ps.LatestProjection != nil && ps.LatestProjectionDigest != "" {
		cp := *ps.LatestProjection
		ch.latestProjection = &cp
		ch.latestProjectionDigest = ps.LatestProjectionDigest
		ch.projectionsByPin[ps.LatestProjectionDigest] = cp
	}

	runner, err := mater.NewWithReducer(cfg.Manifest.Scope, &commitmentAdapter{parent: ch}, prog, limits, cfg.Options)
	if err != nil {
		return nil, err
	}
	ch.Ada = runner
	return ch, nil
}

func loadPersistedCommitmentState(store *DurableStore) (persistedCommitmentState, error) {
	raw := store.CommitmentState()
	if len(raw) == 0 {
		return persistedCommitmentState{}, nil
	}
	var ps persistedCommitmentState
	if err := json.Unmarshal(raw, &ps); err != nil {
		return persistedCommitmentState{}, fmt.Errorf("ada: decode persisted commitment state: %w", err)
	}
	return ps, nil
}

// Plan returns a copy of the compiled *graph.Plan bound to h.
func (h *CommitmentHost) Plan() *graph.Plan { return h.program.Plan() }

// Profile returns the immutable kernel.Profile bound to h.
func (h *CommitmentHost) Profile() kernel.Profile { return h.profile }

// Engine returns the selected CommitmentEngine ("fari" or "go").
func (h *CommitmentHost) Engine() CommitmentEngine { return h.engine }

// Store returns the underlying DurableStore.
func (h *CommitmentHost) Store() *DurableStore { return h.store }

// SlotCeiling returns the host's configured maximum slot ceiling.
func (h *CommitmentHost) SlotCeiling() int64 { return h.slotCeiling }

// ActiveGrants returns a copy of the monotonically narrowed active rights.
func (h *CommitmentHost) ActiveGrants() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.activeGrants)
}

func (h *CommitmentHost) hasLiveDispatchRightsLocked() bool {
	return slices.Contains(h.activeGrants, CapabilityFollowup) && slices.Contains(h.activeGrants, "dispatch")
}

func (h *CommitmentHost) hasLiveDispatchRights() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.hasLiveDispatchRightsLocked()
}

// UpdateProfile validates manifest and monotonically narrows ActiveGrants
// (rights can be revoked, never widened).
func (h *CommitmentHost) UpdateProfile(manifest mater.ProfileManifest) error {
	if err := mater.ValidateManifest(manifest); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if manifest.Scope != h.manifest.Scope {
		return ErrScopeMismatch
	}
	h.manifest = manifest
	h.activeGrants = mater.NarrowGrant(h.activeGrants, manifest.AllowedRights)
	return nil
}

// LookupDecision retrieves the earliest committed DecisionRecord for key within h's scope.
func (h *CommitmentHost) LookupDecision(key mater.RequestKey) (DecisionRecord, bool) {
	h.mu.Lock()
	scope := h.manifest.Scope
	h.mu.Unlock()
	if key.Scope != scope {
		return DecisionRecord{}, false
	}
	return h.store.DecisionByTrigger(key.Digest())
}

// LookupSlot retrieves the OutboxSlot for opID.
func (h *CommitmentHost) LookupSlot(opID string) (OutboxSlot, bool) {
	return h.store.SlotByID(opID)
}

// LatestProjection returns the latest committed CommitmentProjection, if any.
func (h *CommitmentHost) LatestProjection() (CommitmentProjection, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.latestProjection == nil {
		return CommitmentProjection{}, false
	}
	return *h.latestProjection, true
}

// CommittedTrace returns a copy of the payload-free committed trace persisted in Store.
func (h *CommitmentHost) CommittedTrace() ([]CommitmentTraceRecord, error) {
	ps, err := loadPersistedCommitmentState(h.store)
	if err != nil {
		return nil, err
	}
	out := make([]CommitmentTraceRecord, len(ps.CommittedTrace))
	for i, tr := range ps.CommittedTrace {
		tr.Affected = slices.Clone(tr.Affected)
		tr.SlotNames = slices.Clone(tr.SlotNames)
		tr.OperationIDs = slices.Clone(tr.OperationIDs)
		out[i] = tr
	}
	return out, nil
}

// LastReconcile returns outcomes recorded by the most recent ReconcileOpenSlots call.
func (h *CommitmentHost) LastReconcile() []ReconcileOutcome {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.lastReconcile)
}

// NewProjectionView creates a revocable mater/projection.FencedView tracking
// committed CommitmentProjections. New commitment/observation intake revokes
// the view synchronously before commit; committing a new projection approves it.
func (h *CommitmentHost) NewProjectionView(limits mater.Limits, opts ...mater.Options) (*View[CommitmentProjection], error) {
	var mopts mater.Options
	if len(opts) > 0 {
		mopts = opts[0]
	}
	h.mu.Lock()
	baseScope := h.manifest.Scope
	h.nextSubID++
	subID := h.nextSubID
	h.mu.Unlock()

	projScope := mater.Scope{
		Tenant:      baseScope.Tenant,
		Application: baseScope.Application + "/projection",
		Subject:     baseScope.Subject,
		Kind:        mater.Projection,
	}
	load := func(_ context.Context, pin string, _ mater.Limits) (CommitmentProjection, int, error) {
		h.mu.Lock()
		proj, ok := h.projectionsByPin[pin]
		h.mu.Unlock()
		if !ok {
			return CommitmentProjection{}, 0, errors.New("ada: projection pin not found")
		}
		raw, err := encodeCanonicalJSON(proj)
		if err != nil {
			return CommitmentProjection{}, 0, err
		}
		return proj, len(raw), nil
	}
	decide := func(p CommitmentProjection) (CommitmentProjection, error) { return p, nil }
	v, err := newFencedView(projScope, limits, projection.FencedOptions[CommitmentProjection]{Mater: mopts}, load, decide)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.projSubs[subID] = v
	curPin := h.latestProjectionDigest
	h.mu.Unlock()

	var detachOnce sync.Once
	v.attachInvalidation(func() uint64 { return h.store.Fence().Revision }, func() {
		detachOnce.Do(func() {
			h.mu.Lock()
			delete(h.projSubs, subID)
			h.mu.Unlock()
		})
	})
	if curPin != "" {
		v.Approve(curPin)
	}
	return v, nil
}

func (h *CommitmentHost) projectionSubscriberCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.projSubs)
}

func (h *CommitmentHost) revokeProjectionViews() {
	h.mu.Lock()
	views := make([]*View[CommitmentProjection], 0, len(h.projSubs))
	for _, v := range h.projSubs {
		views = append(views, v)
	}
	h.mu.Unlock()
	for _, v := range views {
		v.Revoke()
	}
}

func (h *CommitmentHost) approveProjectionViews(pin string) {
	h.mu.Lock()
	views := make([]*View[CommitmentProjection], 0, len(h.projSubs))
	for _, v := range h.projSubs {
		views = append(views, v)
	}
	h.mu.Unlock()
	for _, v := range views {
		v.Approve(pin)
	}
}

// BuildCommitmentRequest builds the canonical RequestKey, RequestBinding, and
// IntakeSpec for a CommitmentIntake without embedding transient epoch or plan digests.
func (h *CommitmentHost) BuildCommitmentRequest(authSource, requestID string, in CommitmentIntake) (mater.RequestKey, mater.RequestBinding, IntakeSpec, error) {
	payload, err := encodeCanonicalJSON(in)
	if err != nil {
		return mater.RequestKey{}, mater.RequestBinding{}, IntakeSpec{}, err
	}
	conv := strings.TrimSpace(in.Conversation)
	if conv == "" {
		conv = "commitments"
	}
	h.mu.Lock()
	scope := h.manifest.Scope
	h.mu.Unlock()

	dest := strings.TrimSpace(in.Commitment.Destination)
	purpose := strings.TrimSpace(in.Commitment.Purpose)
	if dest == "" || purpose == "" {
		return mater.RequestKey{}, mater.RequestBinding{}, IntakeSpec{}, errors.New("ada: commitment destination and purpose are required")
	}
	maxCost := in.Commitment.EstimatedCost
	if maxCost <= 0 {
		return mater.RequestKey{}, mater.RequestBinding{}, IntakeSpec{}, mater.ErrInvalidBudget
	}
	key := mater.RequestKey{
		Scope:      scope,
		AuthSource: authSource,
		RequestID:  requestID,
	}
	bodyDigest := kernel.ContentDigest(payload)
	binding := mater.RequestBinding{
		Destination:  dest,
		Conversation: conv,
		Purpose:      purpose,
		BodyDigest:   bodyDigest,
	}
	spec := IntakeSpec{
		SlotName:    SlotFollowup,
		ActionKind:  "commitment",
		Payload:     string(payload),
		MaxCost:     maxCost,
		InputDigest: bodyDigest,
	}
	return key, binding, spec, nil
}

// Submit durably persists a commitment intake via DurableStore.Intake and
// signals the Mater runner when accepted as ReplayNew.
func (h *CommitmentHost) Submit(authSource, requestID string, in CommitmentIntake) (mater.RequestReplayVerdict, IntakeRecord, error) {
	return h.SubmitWithSignal(authSource, requestID, in, true)
}

// SubmitWithSignal submits a commitment intake with explicit control over
// whether the lossy runner wake signal is emitted (for missed-wake tests).
func (h *CommitmentHost) SubmitWithSignal(authSource, requestID string, in CommitmentIntake, signal bool) (mater.RequestReplayVerdict, IntakeRecord, error) {
	key, binding, spec, err := h.BuildCommitmentRequest(authSource, requestID, in)
	if err != nil {
		return mater.ReplayConflict, IntakeRecord{}, err
	}
	verdict, rec, err := h.store.IntakeBounded(key, binding, spec, h.maxUnconsumed)
	if err != nil {
		return verdict, rec, err
	}
	if verdict == mater.ReplayNew {
		h.revokeProjectionViews()
		if signal {
			h.Signal()
		}
	}
	return verdict, rec, nil
}

func (h *CommitmentHost) sourceLineage(sourceID string) string {
	h.mu.Lock()
	sc := h.manifest.Scope
	h.mu.Unlock()
	return mater.TupleDigest("ada.commitment.lineage/v1", sc.Tenant, sc.Application, sc.Subject, sourceID)
}

func (h *CommitmentHost) buildSources(in CommitmentIntake, prior []persistedSourceEntry) ([]kernel.SourceEntry, []string, error) {
	priorByID := make(map[string]persistedSourceEntry, len(prior))
	for _, p := range prior {
		priorByID[p.ID] = p
	}
	mk := func(id, schema string, status kernel.SourceStatus, val any, forceAdvance bool) (kernel.SourceEntry, bool, error) {
		if status == "" {
			status = kernel.SourceValid
		}
		var (
			raw    []byte
			digest string
			err    error
		)
		if status == kernel.SourceValid {
			raw, err = encodeCanonicalJSON(val)
			if err != nil {
				return kernel.SourceEntry{}, false, err
			}
			digest = kernel.ContentDigest(raw)
		}
		lineage := h.sourceLineage(id)
		var rev uint64 = 1
		changed := true
		if explicit, ok := in.SourceRevisions[id]; ok {
			rev = explicit
			if pr, had := priorByID[id]; had {
				changed = pr.LineageDigest != lineage || pr.Revision != rev || pr.Status != status || pr.ContentDigest != digest
			}
		} else if pr, had := priorByID[id]; had {
			same := pr.LineageDigest == lineage && pr.Status == status && pr.ContentDigest == digest
			if same && !forceAdvance {
				rev = pr.Revision
				changed = false
			} else {
				rev = pr.Revision + 1
				changed = true
			}
		}
		return kernel.SourceEntry{
			ID:            id,
			Revision:      rev,
			LineageDigest: lineage,
			Schema:        schema,
			Status:        status,
			ContentDigest: digest,
			Bytes:         raw,
		}, changed, nil
	}

	// On a new obligation intake (!FollowUp), kernel.Prepare requires the
	// commitment RequestSource to be changed and versioned relative to PriorSources.
	hasPrior := len(prior) > 0
	specs := []struct {
		id     string
		schema string
		status kernel.SourceStatus
		val    any
		force  bool
	}{
		{NodeBudget, SchemaBudgetStateV1, in.BudgetStatus, in.Budget, false},
		{NodeCommitment, SchemaCommitmentV1, in.CommitmentStatus, in.Commitment, hasPrior && !in.FollowUp},
		{NodeObservation, SchemaDueObservationV1, in.ObservationStatus, in.Observation, false},
		{NodePermission, SchemaOperatorPermissionV1, in.PermissionStatus, in.Permission, false},
	}
	sources := make([]kernel.SourceEntry, 0, len(specs))
	changed := make([]string, 0, len(specs))
	for _, sp := range specs {
		entry, isChanged, err := mk(sp.id, sp.schema, sp.status, sp.val, sp.force)
		if err != nil {
			return nil, nil, err
		}
		sources = append(sources, entry)
		if !hasPrior || isChanged {
			changed = append(changed, sp.id)
		}
	}
	return sources, changed, nil
}

func toKernelPriorSources(in []persistedSourceEntry) []kernel.SourceEntry {
	if len(in) == 0 {
		return nil
	}
	out := make([]kernel.SourceEntry, len(in))
	for i, p := range in {
		out[i] = kernel.SourceEntry{
			ID:            p.ID,
			Revision:      p.Revision,
			LineageDigest: p.LineageDigest,
			Schema:        p.Schema,
			Status:        p.Status,
			ContentDigest: p.ContentDigest,
		}
	}
	return out
}

func toPersistedSources(in []kernel.SourceEntry) []persistedSourceEntry {
	out := make([]persistedSourceEntry, len(in))
	for i, s := range in {
		out[i] = persistedSourceEntry{
			ID:            s.ID,
			Revision:      s.Revision,
			LineageDigest: s.LineageDigest,
			Schema:        s.Schema,
			Status:        s.Status,
			ContentDigest: s.ContentDigest,
		}
	}
	return out
}

func toKernelCachedView(p *persistedCachedView) *kernel.CachedValue {
	if p == nil {
		return nil
	}
	cv := kernel.CachedValue{
		NodeID:         p.NodeID,
		Schema:         p.Schema,
		Outcome:        p.Outcome,
		Reason:         p.Reason,
		ContentDigest:  p.ContentDigest,
		ProducerPolicy: p.ProducerPolicy,
		PlanDigest:     p.PlanDigest,
		ProfileDigest:  p.ProfileDigest,
		Support:        slices.Clone(p.Support),
	}
	if p.Outcome == kernel.OutcomeValue {
		cv.Value = kernel.NewDataValue(p.Schema, []byte(p.ValueJSON))
	}
	return &cv
}

func toPersistedCachedView(cv kernel.CachedValue) *persistedCachedView {
	out := &persistedCachedView{
		NodeID:         cv.NodeID,
		Schema:         cv.Schema,
		Outcome:        cv.Outcome,
		Reason:         cv.Reason,
		ContentDigest:  cv.ContentDigest,
		ProducerPolicy: cv.ProducerPolicy,
		PlanDigest:     cv.PlanDigest,
		ProfileDigest:  cv.ProfileDigest,
		Support:        slices.Clone(cv.Support),
	}
	if cv.Outcome == kernel.OutcomeValue {
		out.ValueJSON = string(cv.Value.Bytes())
	}
	return out
}

// ReadOnlyRebuild executes the bound commitment graph in ReadOnlyRebuild mode
// (effects suppressed, zero store writes, zero receiver calls).
func (h *CommitmentHost) ReadOnlyRebuild(in CommitmentIntake) (kernel.Proposal, *CommitmentProjection, error) {
	ps, err := loadPersistedCommitmentState(h.store)
	if err != nil {
		return kernel.Proposal{}, nil, err
	}
	sources, changed, err := h.buildSources(in, ps.PriorSources)
	if err != nil {
		return kernel.Proposal{}, nil, err
	}
	trig := mater.TupleDigest("ada.commitment.rebuild/v1", h.plan.Digest(), h.profile.Digest(), strconv.Itoa(len(ps.CommittedTrace)))
	prep, err := h.program.Prepare(kernel.Input{
		Trigger:              trig,
		TriggerBindingDigest: mater.TupleDigest("ada.commitment.rebuild-binding/v1", trig),
		Sources:              sources,
		PriorSources:         toKernelPriorSources(ps.PriorSources),
		Changed:              changed,
		ReadOnlyRebuild:      true,
	})
	if err != nil {
		return kernel.Proposal{}, nil, err
	}
	prop, err := h.program.Decide(prep)
	if err != nil {
		return kernel.Proposal{}, nil, err
	}
	proj, _, err := extractProjectionFromProposal(prop)
	if err != nil {
		return kernel.Proposal{}, nil, err
	}
	return prop, proj, nil
}

func (a *commitmentAdapter) Recover(ctx context.Context, scope mater.Scope) (uint64, error) {
	owner, err := a.parent.store.BeginOwnership(scope)
	if err != nil {
		return 0, err
	}
	// Fail-closed automatic recovery: settles already-applied/rejected receipts
	// and holds uncertain slots without retrying sends or releasing holds.
	if a.parent.receiver != nil && !a.parent.shadowOnly {
		if _, err := a.parent.ReconcileOpenSlots(ctx, false, false); err != nil {
			_ = a.parent.store.EndOwnership(owner)
			return 0, fmt.Errorf("ada: reconcile open slots on recover: %w", err)
		}
	}
	a.parent.mu.Lock()
	a.parent.activeOwner = owner
	a.parent.hasOwner = true
	a.parent.mu.Unlock()
	return owner.Epoch, nil
}

func (a *commitmentAdapter) Next(_ context.Context, owner mater.Owner, limits mater.Limits) (mater.Snapshot[kernel.Prepared], bool, error) {
	var zero mater.Snapshot[kernel.Prepared]
	batch, rev, taskGen, cursor, err := a.parent.store.ReadPendingBatch(owner, 1)
	if err != nil {
		return zero, false, err
	}
	if len(batch) == 0 {
		return zero, false, nil
	}
	rec := batch[0]
	var in CommitmentIntake
	if err := json.Unmarshal([]byte(rec.Spec.Payload), &in); err != nil {
		return zero, false, fmt.Errorf("ada: decode commitment intake payload: %w", err)
	}
	ps, err := loadPersistedCommitmentState(a.parent.store)
	if err != nil {
		return zero, false, err
	}
	sources, changed, err := a.parent.buildSources(in, ps.PriorSources)
	if err != nil {
		return zero, false, err
	}
	reqSource := NodeCommitment
	followUp := in.FollowUp
	if followUp {
		reqSource = ""
	}
	kIn := kernel.Input{
		Trigger:              rec.KeyDigest,
		TriggerBindingDigest: rec.Binding.Digest(),
		RequestSource:        reqSource,
		FollowUp:             followUp,
		Sources:              sources,
		PriorSources:         toKernelPriorSources(ps.PriorSources),
		Changed:              changed,
	}
	if cv := toKernelCachedView(ps.CachedDueView); cv != nil {
		kIn.CachedValues = []kernel.CachedValue{*cv}
	}
	prep, err := a.parent.program.Prepare(kIn)
	if errors.Is(err, kernel.ErrRebuildRequired) {
		// Stale/missing clean boundary parent (e.g. after plan/profile upgrade):
		// run a pure read-only rebuild with effects suppressed to refresh due_view.
		rbIn := kIn
		rbIn.ReadOnlyRebuild = true
		rbIn.RequestSource = ""
		rbIn.FollowUp = false
		rbIn.CachedValues = nil
		rbPrep, rbErr := a.parent.program.Prepare(rbIn)
		if rbErr != nil {
			return zero, false, rbErr
		}
		rbProp, rbErr := a.parent.program.Decide(rbPrep)
		if rbErr != nil {
			return zero, false, rbErr
		}
		if len(rbProp.Slots()) != 0 {
			return zero, false, errors.New("ada: read-only rebuild emitted unexpected slots")
		}
		for _, vd := range rbProp.Views() {
			if vd.NodeID == NodeDueView {
				kIn.CachedValues = []kernel.CachedValue{vd.CachedValue()}
				break
			}
		}
		prep, err = a.parent.program.Prepare(kIn)
	}
	if err != nil {
		return zero, false, err
	}
	guard := mater.Guard{
		Owner:    owner,
		Revision: rev,
		Trigger:  rec.KeyDigest,
		Version:  prep.Version(),
		Step:     uint64(cursor + 1),
	}
	a.parent.mu.Lock()
	a.parent.pending[prep.Version()] = pendingCommitmentPass{
		rec:           rec,
		intake:        in,
		taskGen:       taskGen,
		cursorBefore:  cursor,
		sources:       prep.Sources(),
		priorState:    ps,
		requestSource: reqSource,
		followUp:      followUp,
	}
	a.parent.mu.Unlock()
	byteSize := prep.ByteSize()
	if byteSize <= 0 {
		byteSize = len(rec.Spec.Payload)
	}
	return mater.Snapshot[kernel.Prepared]{
		Guard: guard,
		Items: 1,
		Bytes: byteSize,
		Input: prep,
	}, true, nil
}

func extractProjectionFromProposal(prop kernel.Proposal) (*CommitmentProjection, string, error) {
	for _, vd := range prop.Views() {
		if vd.NodeID != NodeCommitmentProjection {
			continue
		}
		if vd.Outcome != kernel.OutcomeValue {
			return nil, "", nil
		}
		proj, err := decodeStrictJSON[CommitmentProjection](vd.Value.Bytes())
		if err != nil {
			return nil, "", err
		}
		return &proj, vd.ContentDigest, nil
	}
	return nil, "", nil
}

func extractDecisionFromProposal(prop kernel.Proposal) (outcome, disposition, reason, digest string, err error) {
	for _, dr := range prop.Decisions() {
		if dr.NodeID != NodeCommitmentDecision {
			continue
		}
		outcome = string(dr.Outcome)
		reason = dr.Reason
		digest = dr.ContentDigest
		switch dr.Outcome {
		case kernel.OutcomeDeny:
			return outcome, DispositionRefuse, reason, digest, nil
		case kernel.OutcomeAbstain:
			return outcome, DispositionAbstain, reason, digest, nil
		case kernel.OutcomeValue:
			dec, derr := decodeStrictJSON[CommitmentDecision](dr.Value.Bytes())
			if derr != nil {
				return "", "", "", "", derr
			}
			return outcome, dec.Disposition, dec.Reason, digest, nil
		}
	}
	return string(kernel.OutcomeAbstain), DispositionAbstain, "no_decision", "", nil
}

func (a *commitmentAdapter) Commit(_ context.Context, g mater.Guard, prop kernel.Proposal) (mater.Result, error) {
	h := a.parent
	if h.faults != nil && h.faults.BeforeCommit != nil {
		if err := h.faults.BeforeCommit(g); err != nil {
			return mater.Result{}, err
		}
	}
	h.mu.Lock()
	pass, ok := h.pending[g.Version]
	if ok {
		delete(h.pending, g.Version)
	}
	scope := h.manifest.Scope
	h.mu.Unlock()
	if !ok {
		return mater.Result{}, errors.New("ada: missing prepared commitment pass metadata")
	}
	if prop.Version() != g.Version {
		return mater.Result{}, errors.New("ada: proposal version mismatch against guard")
	}

	outcome, disposition, reason, decDigest, err := extractDecisionFromProposal(prop)
	if err != nil {
		return mater.Result{}, err
	}
	proj, projDigest, err := extractProjectionFromProposal(prop)
	if err != nil {
		return mater.Result{}, err
	}

	reqSlots := prop.Slots()
	outSlots := make([]OutboxSlot, 0, len(reqSlots))
	slotNames := make([]string, 0, len(reqSlots))
	for _, rs := range reqSlots {
		payloadBytes := rs.Payload.Bytes()
		inputDigest := rs.Payload.Digest()
		slotName := fmt.Sprintf("%s#%d", rs.Name, pass.rec.Seq)
		outSlots = append(outSlots, OutboxSlot{
			SlotName:     slotName,
			ActionKind:   rs.Name,
			Payload:      string(payloadBytes),
			Destination:  pass.rec.Binding.Destination,
			Purpose:      rs.Purpose,
			InputDigest:  inputDigest,
			PurposeProof: mater.NewPurposeProof(scope, rs.Purpose, inputDigest),
			ModelVersion: h.modelVersion,
			Status:       SlotPlanned,
			MaxCost:      rs.Cost,
		})
		slotNames = append(slotNames, slotName)
	}

	dk := mater.DecisionKeyFromGuard(g)
	decID := dk.Digest()
	opIDs := make([]string, len(slotNames))
	for i, sn := range slotNames {
		opIDs[i] = mater.OperationID(decID, sn)
	}

	nextState := pass.priorState
	nextState.PlanDigest = h.plan.Digest()
	nextState.ProfileDigest = h.profile.Digest()
	nextState.Engine = h.engine
	nextState.PriorSources = toPersistedSources(pass.sources)
	for _, vd := range prop.Views() {
		if vd.NodeID == NodeDueView {
			nextState.CachedDueView = toPersistedCachedView(vd.CachedValue())
		}
	}
	if proj != nil {
		cp := *proj
		nextState.LatestProjection = &cp
		nextState.LatestProjectionDigest = projDigest
	}
	nextState.CommittedTrace = append(slices.Clone(nextState.CommittedTrace), CommitmentTraceRecord{
		Seq:              len(nextState.CommittedTrace) + 1,
		Trigger:          g.Trigger,
		Version:          g.Version,
		PlanDigest:       h.plan.Digest(),
		ProfileDigest:    h.profile.Digest(),
		Affected:         prop.Affected(),
		Outcome:          outcome,
		Disposition:      disposition,
		Reason:           reason,
		ProjectionDigest: projDigest,
		DecisionDigest:   decDigest,
		SlotNames:        slotNames,
		OperationIDs:     opIDs,
	})
	stateRaw, err := json.Marshal(nextState)
	if err != nil {
		return mater.Result{}, fmt.Errorf("ada: encode commitment state: %w", err)
	}

	assignment := &ExecutionAssignment{
		PlanDigest:           h.plan.Digest(),
		ProfileDigest:        h.profile.Digest(),
		Engine:               string(h.engine),
		Disposition:          disposition,
		Reason:               reason,
		TriggerBindingDigest: pass.rec.Binding.Digest(),
		ProjectionDigest:     projDigest,
		RequestSource:        pass.requestSource,
		FollowUp:             pass.followUp,
	}

	res, err := h.store.CommitDecisionAndSlots(g, pass.taskGen, DecisionProposal{
		ModelVersion:    h.modelVersion,
		TaskGeneration:  pass.taskGen,
		CursorAfter:     pass.cursorBefore + 1,
		Slots:           outSlots,
		Assignment:      assignment,
		CommitmentState: stateRaw,
	})
	if err != nil {
		return mater.Result{}, err
	}

	if res.Status == mater.Stale {
		if h.telemetry != nil {
			h.telemetry.Add("staleCommits", 1)
		}
		if h.shadow != nil {
			_ = h.shadow.Add(effect.CounterStaleCommits, 1)
		}
		return res, nil
	}

	if res.Status == mater.Applied {
		if proj != nil && projDigest != "" {
			h.mu.Lock()
			cp := *proj
			h.latestProjection = &cp
			h.latestProjectionDigest = projDigest
			h.projectionsByPin[projDigest] = cp
			h.mu.Unlock()
			h.approveProjectionViews(projDigest)
		}
		if h.telemetry != nil {
			h.recordLegacyComparison(scope, pass, disposition, reason, reqSlots)
		}
	}

	if h.faults != nil && h.faults.AfterCommitBeforeAck != nil {
		if err := h.faults.AfterCommitBeforeAck(g); err != nil {
			return mater.Result{}, err
		}
	}
	return res, nil
}

func (h *CommitmentHost) recordLegacyComparison(scope mater.Scope, pass pendingCommitmentPass, disposition, reason string, reqSlots []kernel.RequestedSlot) {
	legacyFn := LegacyObligationClassifier()
	candID := "ada.commitment." + string(h.engine)
	candSummary := summarizeCandidateProposal(pass.rec, disposition, reason, reqSlots)
	cmp, err := CompareLegacyAndCandidate(
		LegacyDecisionClassifierID,
		legacyFn,
		candID,
		func(CommitmentShadowInput) (CommitmentDecisionSummary, error) { return candSummary, nil },
		CommitmentShadowInput{
			Scope:          scope,
			ModelVersion:   h.modelVersion,
			TaskGeneration: pass.taskGen,
			CursorBefore:   pass.cursorBefore,
			Record:         pass.rec,
		},
	)
	if err == nil {
		_ = h.telemetry.RecordComparison(cmp)
	}
}

func (a *commitmentAdapter) Release(_ context.Context, owner mater.Owner) error {
	a.parent.mu.Lock()
	a.parent.hasOwner = false
	clear(a.parent.pending)
	a.parent.mu.Unlock()
	return a.parent.store.EndOwnership(owner)
}
