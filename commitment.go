package ada

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/ada/internal/commitmentgraph"
	"github.com/WillBeebe/ada/internal/commitmentpolicy"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
)

// Schema, node, reducer, and slot identifiers for Ada's Mater commitment graph.
// All names are strictly ASCII [a-z][a-z0-9_-]{0,63} and contain no Nectere,
// task, or swarm vocabulary.
const (
	SchemaCommitmentV1           = "commitment_v1"
	SchemaDueObservationV1       = "due_observation_v1"
	SchemaBudgetStateV1          = "budget_state_v1"
	SchemaOperatorPermissionV1   = "operator_permission_v1"
	SchemaDueViewV1              = "due_view_v1"
	SchemaCommitmentProjectionV1 = "commitment_projection_v1"
	SchemaCommitmentDecisionV1   = "commitment_decision_v1"
	SchemaFollowupRequestV1      = "followup_request_v1"

	NodeCommitment           = "commitment"
	NodeObservation          = "observation"
	NodeBudget               = "budget"
	NodePermission           = "permission"
	NodeDueView              = "due_view"
	NodeCommitmentProjection = "commitment_projection"
	NodeCommitmentDecision   = "commitment_decision"

	ReducerEvaluateDueView  = "evaluate_due_view"
	ReducerDeriveProjection = "derive_projection"
	ReducerDecideCommitment = "decide_commitment"

	SlotFollowup       = "followup"
	CapabilityFollowup = "followup"
	PurposeFollowup    = "followup"

	CommitmentCostUnit          = "unit"
	CommitmentTelemetryContract = "ada.commitment.telemetry/v1"
	LegacyDecisionClassifierID  = "ada.DecideObligation"
)

// CommitmentEngine selects whether the commitment graph declaration and pure
// reducers are bound from compiled Fari 5 output or the independent Go mirror.
type CommitmentEngine string

const (
	CommitmentEngineFari CommitmentEngine = "fari"
	CommitmentEngineGo   CommitmentEngine = "go"
)

// Disposition values produced by the commitment graph.
const (
	DispositionFollowup = "followup"
	DispositionDefer    = "defer"
	DispositionRefuse   = "refuse"
	DispositionAbstain  = "abstain"
)

var (
	// ErrSelfComparison is returned whenever a shadow comparison attempts to
	// compare the same classifier implementation or identifier against itself.
	ErrSelfComparison = errors.New("ada: shadow comparison must not compare a classifier against itself")
	// ErrShadowOnly is returned when an external side effect is attempted on a
	// senderless shadow-only CommitmentHost.
	ErrShadowOnly = errors.New("ada: shadow-only commitment host forbids external sends")
	// ErrIntakeFull is returned when a new (non-replay) commitment exceeds MaxUnconsumed.
	ErrIntakeFull = errors.New("ada: unconsumed commitment intake capacity exceeded")
	// ErrBudgetCeilingExceeded is returned when a slot or commitment exceeds the active ceiling.
	ErrBudgetCeilingExceeded = errors.New("ada: commitment cost exceeds configured budget ceiling")
)

// CommitmentPolicyPins holds the three 64-lowercase-hex policy digests pinning
// the pure reducers of Ada's commitment graph.
type CommitmentPolicyPins struct {
	DueView    string `json:"dueView"`
	Projection string `json:"projection"`
	Decision   string `json:"decision"`
}

// Validate checks that all three pins are 64 lowercase hex characters.
func (p CommitmentPolicyPins) Validate() error {
	for label, v := range map[string]string{"dueView": p.DueView, "projection": p.Projection, "decision": p.Decision} {
		if !isLowerHex64(v) {
			return fmt.Errorf("ada: invalid commitment policy pin %s: must be 64 lowercase hex chars", label)
		}
	}
	return nil
}

// DefaultCommitmentFariPins derives distinct 64-lowercase-hex policy pins from
// the separately compiled commitmentpolicy Fari 5 artifact digests.
func DefaultCommitmentFariPins() CommitmentPolicyPins {
	derive := func(reducer string) string {
		return mater.TupleDigest(
			"ada.commitment.policy/v1",
			reducer,
			commitmentpolicy.FariSourceDigest,
			commitmentpolicy.FariInterfaceDigest,
			commitmentpolicy.FariPlanDigest,
		)
	}
	return CommitmentPolicyPins{
		DueView:    derive(ReducerEvaluateDueView),
		Projection: derive(ReducerDeriveProjection),
		Decision:   derive(ReducerDecideCommitment),
	}
}

// GeneratedArtifactMetadata exposes compiler-emitted digests for a generated Fari 5 unit.
type GeneratedArtifactMetadata struct {
	ABI             string `json:"abi"`
	Edition         string `json:"edition"`
	Module          string `json:"module"`
	Target          string `json:"target"`
	CompilerProfile string `json:"compilerProfile"`
	SourceDigest    string `json:"sourceDigest"`
	InterfaceDigest string `json:"interfaceDigest"`
	PlanDigest      string `json:"planDigest"`
}

// CommitmentArtifactMetadata returns the metadata emitted by faric for the
// independently compiled commitment graph and commitment policy units.
func CommitmentArtifactMetadata() (graphMeta, policyMeta GeneratedArtifactMetadata) {
	graphMeta = GeneratedArtifactMetadata{
		ABI:             commitmentgraph.FariABI,
		Edition:         commitmentgraph.FariEdition,
		Module:          commitmentgraph.FariModule,
		Target:          commitmentgraph.FariTarget,
		CompilerProfile: commitmentgraph.FariCompilerProfile,
		SourceDigest:    commitmentgraph.FariSourceDigest,
		InterfaceDigest: commitmentgraph.FariInterfaceDigest,
		PlanDigest:      commitmentgraph.FariPlanDigest,
	}
	policyMeta = GeneratedArtifactMetadata{
		ABI:             commitmentpolicy.FariABI,
		Edition:         commitmentpolicy.FariEdition,
		Module:          commitmentpolicy.FariModule,
		Target:          commitmentpolicy.FariTarget,
		CompilerProfile: commitmentpolicy.FariCompilerProfile,
		SourceDigest:    commitmentpolicy.FariSourceDigest,
		InterfaceDigest: commitmentpolicy.FariInterfaceDigest,
		PlanDigest:      commitmentpolicy.FariPlanDigest,
	}
	return graphMeta, policyMeta
}

// PendingCommitment is the canonical commitment_v1 input value (identifiers and
// digests only; never raw prompts, transcripts, credentials, or file paths).
type PendingCommitment struct {
	ID            string `json:"id"`
	Destination   string `json:"destination"`
	Purpose       string `json:"purpose"`
	Status        string `json:"status"`
	DueAt         int64  `json:"dueAt"`
	EstimatedCost int64  `json:"estimatedCost"`
	PayloadDigest string `json:"payloadDigest"`
}

// DueObservation is the canonical due_observation_v1 input value carrying
// explicit recorded time and observation status (reducers never read wall time).
type DueObservation struct {
	ObservedAt       int64  `json:"observedAt"`
	SnoozedUntil     int64  `json:"snoozedUntil"`
	AlreadySatisfied bool   `json:"alreadySatisfied"`
	State            string `json:"state"`
	ReadingRef       string `json:"readingRef"`
}

// BudgetState is the canonical budget_state_v1 input value.
type BudgetState struct {
	Available int64 `json:"available"`
	Ceiling   int64 `json:"ceiling"`
}

// OperatorPermission is the canonical operator_permission_v1 input value.
type OperatorPermission struct {
	Allowed      bool   `json:"allowed"`
	Revoked      bool   `json:"revoked"`
	Purpose      string `json:"purpose"`
	PrincipalRef string `json:"principalRef"`
}

// DueView is the intermediate due_view_v1 output derived strictly from
// commitment and observation so budget/permission changes reuse it when clean.
type DueView struct {
	CommitmentID  string `json:"commitmentId"`
	Destination   string `json:"destination"`
	Purpose       string `json:"purpose"`
	PayloadDigest string `json:"payloadDigest"`
	ReadingRef    string `json:"readingRef"`
	State         string `json:"state"`
	Reason        string `json:"reason"`
	EstimatedCost int64  `json:"estimatedCost"`
	DueAt         int64  `json:"dueAt"`
	ObservedAt    int64  `json:"observedAt"`
	IsDue         bool   `json:"isDue"`
}

// CommitmentProjection is the commitment_projection_v1 view output combining
// due status, budget, and operator permission.
type CommitmentProjection struct {
	CommitmentID    string `json:"commitmentId"`
	Destination     string `json:"destination"`
	Purpose         string `json:"purpose"`
	PayloadDigest   string `json:"payloadDigest"`
	ReadingRef      string `json:"readingRef"`
	State           string `json:"state"`
	Disposition     string `json:"disposition"`
	Reason          string `json:"reason"`
	EstimatedCost   int64  `json:"estimatedCost"`
	BudgetAvailable int64  `json:"budgetAvailable"`
	BudgetCeiling   int64  `json:"budgetCeiling"`
	Affordable      bool   `json:"affordable"`
	WithinCeiling   bool   `json:"withinCeiling"`
	Permitted       bool   `json:"permitted"`
	Revoked         bool   `json:"revoked"`
}

// CommitmentDecision is the commitment_decision_v1 output emitted when a
// decision node produces OutcomeValue (followup or defer). Refusals emit
// kernel.OutcomeDeny without a payload value per CONTRACT.md §2.
type CommitmentDecision struct {
	CommitmentID string `json:"commitmentId"`
	Disposition  string `json:"disposition"`
	Reason       string `json:"reason"`
	Cost         int64  `json:"cost"`
}

// FollowupRequest is the canonical followup_request_v1 slot payload.
type FollowupRequest struct {
	CommitmentID  string `json:"commitmentId"`
	Destination   string `json:"destination"`
	Purpose       string `json:"purpose"`
	PayloadDigest string `json:"payloadDigest"`
	ReadingRef    string `json:"readingRef"`
	Cost          int64  `json:"cost"`
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < 64; i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func isBoundedToken(s string, minLen, maxLen int) bool {
	if !utf8.ValidString(s) || len(s) < minLen || len(s) > maxLen {
		return false
	}
	return strings.TrimSpace(s) == s && !strings.ContainsAny(s, " \t\r\n")
}

func isSchemaName(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	if s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func validatePendingCommitment(c PendingCommitment) error {
	if !isBoundedToken(c.ID, 1, 64) {
		return errors.New("invalid commitment id")
	}
	if !isBoundedToken(c.Destination, 1, 64) {
		return errors.New("invalid commitment destination")
	}
	if !isSchemaName(c.Purpose) {
		return errors.New("invalid commitment purpose")
	}
	if !isBoundedToken(c.Status, 1, 32) {
		return errors.New("invalid commitment status")
	}
	if c.DueAt < 0 {
		return errors.New("negative commitment dueAt")
	}
	if c.EstimatedCost < 0 {
		return errors.New("negative commitment estimatedCost")
	}
	if !isBoundedToken(c.PayloadDigest, 1, 128) {
		return errors.New("invalid commitment payloadDigest")
	}
	return nil
}

func validateDueObservation(o DueObservation) error {
	if o.ObservedAt < 0 || o.SnoozedUntil < 0 {
		return errors.New("negative observation timestamp")
	}
	if !isBoundedToken(o.State, 1, 32) {
		return errors.New("invalid observation state")
	}
	if !isBoundedToken(o.ReadingRef, 1, 64) {
		return errors.New("invalid observation readingRef")
	}
	return nil
}

func validateBudgetState(b BudgetState) error {
	if b.Available < 0 || b.Ceiling < 0 {
		return errors.New("negative budget value")
	}
	return nil
}

func validateOperatorPermission(p OperatorPermission) error {
	if !isSchemaName(p.Purpose) {
		return errors.New("invalid permission purpose")
	}
	if !isBoundedToken(p.PrincipalRef, 1, 64) {
		return errors.New("invalid permission principalRef")
	}
	return nil
}

func decodeStrictJSON[T any](raw []byte) (T, error) {
	var zero T
	if !utf8.Valid(raw) {
		return zero, errors.New("invalid UTF-8 JSON")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var out T
	if err := dec.Decode(&out); err != nil {
		return zero, err
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return zero, errors.New("trailing JSON data")
	}
	return out, nil
}

func encodeCanonicalJSON(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return raw, nil
}

func codecFor[T any](schema, version string, validate func(T) error) kernel.CodecSpec {
	return kernel.CodecSpec{
		Schema:  schema,
		Version: version,
		Digest:  mater.TupleDigest("ada.commitment.codec/v1", schema, version),
		Validate: func(raw []byte) error {
			val, err := decodeStrictJSON[T](raw)
			if err != nil {
				return err
			}
			if validate != nil {
				return validate(val)
			}
			return nil
		},
	}
}

// CommitmentCodecs returns the strict schema codec set for Ada's commitment graph.
func CommitmentCodecs() []kernel.CodecSpec {
	return []kernel.CodecSpec{
		codecFor(SchemaCommitmentV1, "1", validatePendingCommitment),
		codecFor(SchemaDueObservationV1, "1", validateDueObservation),
		codecFor(SchemaBudgetStateV1, "1", validateBudgetState),
		codecFor(SchemaOperatorPermissionV1, "1", validateOperatorPermission),
		codecFor(SchemaDueViewV1, "1", func(v DueView) error {
			if !isBoundedToken(v.CommitmentID, 1, 64) || !isBoundedToken(v.State, 1, 32) || !isSchemaName(v.Reason) {
				return errors.New("invalid due view")
			}
			return nil
		}),
		codecFor(SchemaCommitmentProjectionV1, "1", func(v CommitmentProjection) error {
			if !isBoundedToken(v.CommitmentID, 1, 64) || !isSchemaName(v.Disposition) || !isSchemaName(v.Reason) {
				return errors.New("invalid commitment projection")
			}
			return nil
		}),
		codecFor(SchemaCommitmentDecisionV1, "1", func(v CommitmentDecision) error {
			if !isBoundedToken(v.CommitmentID, 1, 64) || !isSchemaName(v.Disposition) || !isSchemaName(v.Reason) || v.Cost < 0 {
				return errors.New("invalid commitment decision")
			}
			return nil
		}),
		codecFor(SchemaFollowupRequestV1, "1", func(v FollowupRequest) error {
			if !isBoundedToken(v.CommitmentID, 1, 64) || !isBoundedToken(v.Destination, 1, 64) || !isSchemaName(v.Purpose) || v.Cost <= 0 {
				return errors.New("invalid followup request")
			}
			return nil
		}),
	}
}

func followupSlotDecl(slotCeiling int64, includeSlots bool) []graph.Slot {
	if !includeSlots {
		return []graph.Slot{}
	}
	return []graph.Slot{{
		Name:       SlotFollowup,
		Capability: CapabilityFollowup,
		Purpose:    PurposeFollowup,
		Schema:     SchemaFollowupRequestV1,
		Ceiling:    slotCeiling,
	}}
}

// CommitmentGraphSpec constructs Ada's commitment graph declaration using native
// Go structs (independent of generated Fari code).
func CommitmentGraphSpec(pins CommitmentPolicyPins, slotCeiling int64, includeSlots bool) graph.Spec {
	return graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: NodeCommitment, Kind: graph.KindInput, Output: SchemaCommitmentV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: NodeObservation, Kind: graph.KindInput, Output: SchemaDueObservationV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: NodeBudget, Kind: graph.KindInput, Output: SchemaBudgetStateV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: NodePermission, Kind: graph.KindInput, Output: SchemaOperatorPermissionV1, Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{
				ID:      NodeDueView,
				Kind:    graph.KindView,
				Output:  SchemaDueViewV1,
				Reducer: ReducerEvaluateDueView,
				Policy:  pins.DueView,
				Inputs: []graph.Port{
					{Name: "commitment", From: NodeCommitment, Schema: SchemaCommitmentV1},
					{Name: "observation", From: NodeObservation, Schema: SchemaDueObservationV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      NodeCommitmentProjection,
				Kind:    graph.KindView,
				Output:  SchemaCommitmentProjectionV1,
				Reducer: ReducerDeriveProjection,
				Policy:  pins.Projection,
				Inputs: []graph.Port{
					{Name: "budget", From: NodeBudget, Schema: SchemaBudgetStateV1},
					{Name: "due", From: NodeDueView, Schema: SchemaDueViewV1},
					{Name: "permission", From: NodePermission, Schema: SchemaOperatorPermissionV1},
				},
				Slots: []graph.Slot{},
			},
			{
				ID:      NodeCommitmentDecision,
				Kind:    graph.KindDecision,
				Output:  SchemaCommitmentDecisionV1,
				Reducer: ReducerDecideCommitment,
				Policy:  pins.Decision,
				Inputs: []graph.Port{
					{Name: "projection", From: NodeCommitmentProjection, Schema: SchemaCommitmentProjectionV1},
				},
				Slots: followupSlotDecl(slotCeiling, includeSlots),
			},
		},
	}
}

func mapFariGraphDecl(decl commitmentgraph.GraphDecl) graph.Spec {
	nodes := make([]graph.Node, len(decl.Nodes))
	for i, n := range decl.Nodes {
		ports := make([]graph.Port, len(n.Inputs))
		for j, p := range n.Inputs {
			ports[j] = graph.Port{Name: p.Name, From: p.FromNode, Schema: p.Schema}
		}
		slots := make([]graph.Slot, len(n.Slots))
		for j, s := range n.Slots {
			slots[j] = graph.Slot{Name: s.Name, Capability: s.Capability, Purpose: s.Purpose, Schema: s.Schema, Ceiling: s.Ceiling}
		}
		nodes[i] = graph.Node{
			ID:      n.Id,
			Kind:    n.Kind,
			Output:  n.Output,
			Reducer: n.Reducer,
			Policy:  n.Policy,
			Inputs:  ports,
			Slots:   slots,
		}
	}
	return graph.Spec{Schema: decl.Schema, Nodes: nodes}
}

// CommitmentGraphSpecFromFari builds Ada's commitment graph declaration from the
// compiled Fari 5 unit commitmentgraph.
func CommitmentGraphSpecFromFari(pins CommitmentPolicyPins, slotCeiling int64, includeSlots bool) (graph.Spec, error) {
	decl, err := commitmentgraph.TryCommitmentGraph(pins.DueView, pins.Projection, pins.Decision, slotCeiling, includeSlots)
	if err != nil {
		return graph.Spec{}, err
	}
	return mapFariGraphDecl(decl), nil
}

// CommitmentGraphSpecFromFariReordered builds the reversed-node/reversed-port
// declaration from Fari 5 to verify declaration-order invariance after graph.Compile.
func CommitmentGraphSpecFromFariReordered(pins CommitmentPolicyPins, slotCeiling int64, includeSlots bool) (graph.Spec, error) {
	decl, err := commitmentgraph.TryCommitmentGraphReordered(pins.DueView, pins.Projection, pins.Decision, slotCeiling, includeSlots)
	if err != nil {
		return graph.Spec{}, err
	}
	return mapFariGraphDecl(decl), nil
}

// CompileCommitmentPlan compiles Ada's commitment graph through the selected
// engine (Fari or native Go) using the shared mater/graph.Compile validator.
func CompileCommitmentPlan(engine CommitmentEngine, pins CommitmentPolicyPins, slotCeiling int64, includeSlots bool, limits graph.Limits) (*graph.Plan, error) {
	if err := pins.Validate(); err != nil {
		return nil, err
	}
	var (
		spec graph.Spec
		err  error
	)
	switch engine {
	case CommitmentEngineFari:
		spec, err = CommitmentGraphSpecFromFari(pins, slotCeiling, includeSlots)
		if err != nil {
			return nil, err
		}
	case CommitmentEngineGo:
		spec = CommitmentGraphSpec(pins, slotCeiling, includeSlots)
	default:
		return nil, fmt.Errorf("ada: unknown commitment engine %q", engine)
	}
	return graph.Compile(spec, limits)
}

// DefaultCommitmentMaterLimits returns deterministic finite runner limits for
// Ada's commitment host.
func DefaultCommitmentMaterLimits() mater.Limits {
	return mater.Limits{
		MaxItems:     8,
		MaxBytes:     16384,
		PassTimeout:  2 * time.Second,
		Reconcile:    time.Hour,
		Yield:        time.Millisecond,
		StaleRetries: 2,
	}
}

// DefaultCommitmentPassLimits returns deterministic finite kernel pass limits.
func DefaultCommitmentPassLimits(slotCeiling int64, includeSlots bool) kernel.PassLimits {
	pl := kernel.PassLimits{
		MaxEvaluations:    8,
		MaxPayloadBytes:   4096,
		MaxTransientBytes: 32768,
		MaxTraceEntries:   8,
		MaxProposedSlots:  0,
		MaxSlotCost:       0,
	}
	if includeSlots {
		pl.MaxProposedSlots = 1
		pl.MaxSlotCost = slotCeiling
	}
	return pl
}

// DefaultCommitmentManifest builds a validated ProfileManifest for an Ada
// commitment scope.
func DefaultCommitmentManifest(scope mater.Scope, version string, allowedRights []string) mater.ProfileManifest {
	if strings.TrimSpace(version) == "" {
		version = "ada-commitment/v1"
	}
	rights := slices.Clone(allowedRights)
	if rights == nil && scope.Kind == mater.Obligation {
		rights = []string{"plan", "dispatch", CapabilityFollowup, "reconcile"}
	}
	return mater.ProfileManifest{
		Scope:             scope,
		ProfileVersion:    version,
		InputSchema:       SchemaCommitmentV1,
		OutputSchema:      SchemaCommitmentDecisionV1,
		Limits:            DefaultCommitmentMaterLimits(),
		PermittedEvidence: []string{SchemaCommitmentV1, SchemaDueObservationV1, SchemaBudgetStateV1, SchemaOperatorPermissionV1},
		PermittedOutputs:  []string{SchemaCommitmentDecisionV1},
		AllowedRights:     rights,
	}
}

// NewCommitmentProfile builds a validated immutable kernel.Profile for Ada's
// commitment graph using explicit (Capability, Purpose) slot authorization.
func NewCommitmentProfile(
	manifest mater.ProfileManifest,
	pins CommitmentPolicyPins,
	graphLimits graph.Limits,
	passLimits kernel.PassLimits,
	includeSlots bool,
) (kernel.Profile, error) {
	if err := pins.Validate(); err != nil {
		return kernel.Profile{}, err
	}
	if graphLimits == (graph.Limits{}) {
		graphLimits = graph.DefaultLimits()
	}
	var (
		purposes  []string
		slotPairs []kernel.CapabilityPurpose
	)
	if manifest.Scope.Kind == mater.Obligation && includeSlots {
		purposes = []string{PurposeFollowup}
		slotPairs = []kernel.CapabilityPurpose{{Capability: CapabilityFollowup, Purpose: PurposeFollowup}}
	} else {
		purposes = []string{}
		slotPairs = []kernel.CapabilityPurpose{}
	}
	return kernel.NewProfile(kernel.ProfileSpec{
		Manifest:         manifest,
		GraphLimits:      graphLimits,
		PassLimits:       passLimits,
		CostUnit:         CommitmentCostUnit,
		Codecs:           CommitmentCodecs(),
		AllowedPurposes:  purposes,
		AllowedSlotPairs: slotPairs,
		ApprovedPolicies: []kernel.PolicyApproval{
			{Reducer: ReducerDecideCommitment, Policy: pins.Decision, ImplementationDigest: commitmentpolicy.FariPlanDigest},
			{Reducer: ReducerDeriveProjection, Policy: pins.Projection, ImplementationDigest: commitmentpolicy.FariPlanDigest},
			{Reducer: ReducerEvaluateDueView, Policy: pins.DueView, ImplementationDigest: commitmentpolicy.FariPlanDigest},
		},
	})
}

func namedInputBytes(inputs []kernel.NamedValue, port string) ([]byte, error) {
	for _, nv := range inputs {
		if nv.Port() == port {
			return nv.Value().Bytes(), nil
		}
	}
	return nil, fmt.Errorf("ada: missing input port %q", port)
}

func buildCommitmentBindings(
	pins CommitmentPolicyPins,
	slotCeiling int64,
	includeSlots bool,
	onEval func(reducer string),
	evalDue func(commitmentpolicy.DueViewInput) (commitmentpolicy.DueViewOutput, error),
	evalProj func(commitmentpolicy.ProjectionInput) (commitmentpolicy.ProjectionOutput, error),
	evalDec func(commitmentpolicy.DecisionInput) (commitmentpolicy.DecisionOutput, error),
) []kernel.Binding {
	dueFn := func(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
		if onEval != nil {
			onEval(ReducerEvaluateDueView)
		}
		cRaw, err := namedInputBytes(inputs, "commitment")
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		oRaw, err := namedInputBytes(inputs, "observation")
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		c, err := decodeStrictJSON[PendingCommitment](cRaw)
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		o, err := decodeStrictJSON[DueObservation](oRaw)
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		out, err := evalDue(commitmentpolicy.DueViewInput{
			CommitmentStatus: c.Status,
			DueAt:            c.DueAt,
			ObservedAt:       o.ObservedAt,
			SnoozedUntil:     o.SnoozedUntil,
			AlreadySatisfied: o.AlreadySatisfied,
			ObservationState: o.State,
		})
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		if !out.Valid {
			return kernel.ReducerOutput{Outcome: kernel.OutcomeAbstain, Reason: out.Reason}, nil
		}
		dv := DueView{
			CommitmentID:  c.ID,
			Destination:   c.Destination,
			Purpose:       c.Purpose,
			PayloadDigest: c.PayloadDigest,
			ReadingRef:    o.ReadingRef,
			State:         out.State,
			Reason:        out.Reason,
			EstimatedCost: c.EstimatedCost,
			DueAt:         c.DueAt,
			ObservedAt:    o.ObservedAt,
			IsDue:         out.IsDue,
		}
		raw, err := encodeCanonicalJSON(dv)
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		return kernel.ReducerOutput{
			Outcome: kernel.OutcomeValue,
			Reason:  out.Reason,
			Value:   kernel.NewDataValue(SchemaDueViewV1, raw),
		}, nil
	}

	projFn := func(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
		if onEval != nil {
			onEval(ReducerDeriveProjection)
		}
		bRaw, err := namedInputBytes(inputs, "budget")
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		dRaw, err := namedInputBytes(inputs, "due")
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		pRaw, err := namedInputBytes(inputs, "permission")
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		b, err := decodeStrictJSON[BudgetState](bRaw)
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		d, err := decodeStrictJSON[DueView](dRaw)
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		p, err := decodeStrictJSON[OperatorPermission](pRaw)
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		out, err := evalProj(commitmentpolicy.ProjectionInput{
			DueState:          d.State,
			EstimatedCost:     d.EstimatedCost,
			CommitmentPurpose: d.Purpose,
			BudgetAvailable:   b.Available,
			BudgetCeiling:     b.Ceiling,
			PermissionAllowed: p.Allowed,
			PermissionRevoked: p.Revoked,
			PermissionPurpose: p.Purpose,
		})
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		if !out.Valid {
			return kernel.ReducerOutput{Outcome: kernel.OutcomeAbstain, Reason: out.Reason}, nil
		}
		proj := CommitmentProjection{
			CommitmentID:    d.CommitmentID,
			Destination:     d.Destination,
			Purpose:         d.Purpose,
			PayloadDigest:   d.PayloadDigest,
			ReadingRef:      d.ReadingRef,
			State:           d.State,
			Disposition:     out.Disposition,
			Reason:          out.Reason,
			EstimatedCost:   d.EstimatedCost,
			BudgetAvailable: b.Available,
			BudgetCeiling:   b.Ceiling,
			Affordable:      out.Affordable,
			WithinCeiling:   out.WithinCeiling,
			Permitted:       out.Permitted,
			Revoked:         out.Revoked,
		}
		raw, err := encodeCanonicalJSON(proj)
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		return kernel.ReducerOutput{
			Outcome: kernel.OutcomeValue,
			Reason:  out.Reason,
			Value:   kernel.NewDataValue(SchemaCommitmentProjectionV1, raw),
		}, nil
	}

	decFn := func(inputs []kernel.NamedValue) (kernel.ReducerOutput, error) {
		if onEval != nil {
			onEval(ReducerDecideCommitment)
		}
		pRaw, err := namedInputBytes(inputs, "projection")
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		proj, err := decodeStrictJSON[CommitmentProjection](pRaw)
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		out, err := evalDec(commitmentpolicy.DecisionInput{
			Disposition:   proj.Disposition,
			Reason:        proj.Reason,
			EstimatedCost: proj.EstimatedCost,
			SlotCeiling:   slotCeiling,
			IncludeSlots:  includeSlots,
		})
		if err != nil {
			return kernel.ReducerOutput{}, err
		}
		switch kernel.Outcome(out.Outcome) {
		case kernel.OutcomeDeny:
			return kernel.ReducerOutput{Outcome: kernel.OutcomeDeny, Reason: out.Reason}, nil
		case kernel.OutcomeAbstain:
			return kernel.ReducerOutput{Outcome: kernel.OutcomeAbstain, Reason: out.Reason}, nil
		case kernel.OutcomeValue:
			dec := CommitmentDecision{
				CommitmentID: proj.CommitmentID,
				Disposition:  out.Disposition,
				Reason:       out.Reason,
				Cost:         out.SlotCost,
			}
			raw, err := encodeCanonicalJSON(dec)
			if err != nil {
				return kernel.ReducerOutput{}, err
			}
			res := kernel.ReducerOutput{
				Outcome: kernel.OutcomeValue,
				Reason:  out.Reason,
				Value:   kernel.NewDataValue(SchemaCommitmentDecisionV1, raw),
			}
			if out.EmitSlot {
				req := FollowupRequest{
					CommitmentID:  proj.CommitmentID,
					Destination:   proj.Destination,
					Purpose:       proj.Purpose,
					PayloadDigest: proj.PayloadDigest,
					ReadingRef:    proj.ReadingRef,
					Cost:          out.SlotCost,
				}
				reqRaw, err := encodeCanonicalJSON(req)
				if err != nil {
					return kernel.ReducerOutput{}, err
				}
				res.Slots = []kernel.SlotProposal{{
					Name:    SlotFollowup,
					Payload: kernel.NewDataValue(SchemaFollowupRequestV1, reqRaw),
					Cost:    out.SlotCost,
				}}
			}
			return res, nil
		default:
			return kernel.ReducerOutput{}, fmt.Errorf("ada: invalid decision outcome %q", out.Outcome)
		}
	}

	return []kernel.Binding{
		{
			Reducer: ReducerEvaluateDueView,
			Policy:  pins.DueView,
			Inputs: []kernel.PortSpec{
				{Name: "commitment", Schema: SchemaCommitmentV1},
				{Name: "observation", Schema: SchemaDueObservationV1},
			},
			Output: SchemaDueViewV1,
			Fn:     dueFn,
		},
		{
			Reducer: ReducerDeriveProjection,
			Policy:  pins.Projection,
			Inputs: []kernel.PortSpec{
				{Name: "budget", Schema: SchemaBudgetStateV1},
				{Name: "due", Schema: SchemaDueViewV1},
				{Name: "permission", Schema: SchemaOperatorPermissionV1},
			},
			Output: SchemaCommitmentProjectionV1,
			Fn:     projFn,
		},
		{
			Reducer: ReducerDecideCommitment,
			Policy:  pins.Decision,
			Inputs: []kernel.PortSpec{
				{Name: "projection", Schema: SchemaCommitmentProjectionV1},
			},
			Output: SchemaCommitmentDecisionV1,
			Slots:  followupSlotDecl(slotCeiling, includeSlots),
			Fn:     decFn,
		},
	}
}

// CommitmentFariBindings returns kernel reducer bindings backed directly by the
// compiled Fari 5 commitmentpolicy package.
func CommitmentFariBindings(pins CommitmentPolicyPins, slotCeiling int64, includeSlots bool, onEval func(string)) []kernel.Binding {
	return buildCommitmentBindings(
		pins,
		slotCeiling,
		includeSlots,
		onEval,
		commitmentpolicy.TryEvaluateDueView,
		commitmentpolicy.TryDeriveProjection,
		commitmentpolicy.TryDecideCommitment,
	)
}

// CommitmentGoBindings returns independently implemented pure Go reducer
// bindings matching the commitmentpolicy contract (used for Go/Fari parity).
func CommitmentGoBindings(pins CommitmentPolicyPins, slotCeiling int64, includeSlots bool, onEval func(string)) []kernel.Binding {
	return buildCommitmentBindings(
		pins,
		slotCeiling,
		includeSlots,
		onEval,
		nativeEvaluateDueView,
		nativeDeriveProjection,
		nativeDecideCommitment,
	)
}

func nativeEvaluateDueView(in commitmentpolicy.DueViewInput) (commitmentpolicy.DueViewOutput, error) {
	if !utf8.ValidString(in.CommitmentStatus) || len(in.CommitmentStatus) < 1 || len(in.CommitmentStatus) > 32 {
		return commitmentpolicy.DueViewOutput{}, errors.New("F5-BOUND: commitment_status out of bounds")
	}
	if !utf8.ValidString(in.ObservationState) || len(in.ObservationState) < 1 || len(in.ObservationState) > 32 {
		return commitmentpolicy.DueViewOutput{}, errors.New("F5-BOUND: observation_state out of bounds")
	}
	if in.DueAt < 0 || in.ObservedAt < 0 || in.SnoozedUntil < 0 {
		return commitmentpolicy.DueViewOutput{Valid: false, State: "invalid", Reason: "invalid_timestamp"}, nil
	}
	switch in.CommitmentStatus {
	case "cancelled":
		return commitmentpolicy.DueViewOutput{Valid: true, State: "cancelled", Reason: "commitment_cancelled"}, nil
	case "resolved":
		return commitmentpolicy.DueViewOutput{Valid: true, State: "satisfied", Reason: "commitment_satisfied"}, nil
	case "pending":
	default:
		if in.AlreadySatisfied || in.ObservationState == "satisfied" {
			return commitmentpolicy.DueViewOutput{Valid: true, State: "satisfied", Reason: "commitment_satisfied"}, nil
		}
		return commitmentpolicy.DueViewOutput{Valid: false, State: "invalid", Reason: "invalid_commitment_status"}, nil
	}
	if in.AlreadySatisfied || in.ObservationState == "satisfied" {
		return commitmentpolicy.DueViewOutput{Valid: true, State: "satisfied", Reason: "commitment_satisfied"}, nil
	}
	switch in.ObservationState {
	case "unknown":
		return commitmentpolicy.DueViewOutput{Valid: false, State: "unknown", Reason: "observation_unknown"}, nil
	case "open", "due", "not_due", "snoozed":
		if in.SnoozedUntil > in.ObservedAt {
			return commitmentpolicy.DueViewOutput{Valid: true, State: "snoozed", Reason: "commitment_snoozed"}, nil
		}
		if in.ObservationState == "not_due" || in.ObservedAt < in.DueAt {
			return commitmentpolicy.DueViewOutput{Valid: true, State: "upcoming", Reason: "not_yet_due"}, nil
		}
		return commitmentpolicy.DueViewOutput{Valid: true, State: "due", Reason: "commitment_due", IsDue: true}, nil
	default:
		return commitmentpolicy.DueViewOutput{Valid: false, State: "invalid", Reason: "invalid_observation_state"}, nil
	}
}

func nativeDeriveProjection(in commitmentpolicy.ProjectionInput) (commitmentpolicy.ProjectionOutput, error) {
	if !utf8.ValidString(in.DueState) || len(in.DueState) < 1 || len(in.DueState) > 32 {
		return commitmentpolicy.ProjectionOutput{}, errors.New("F5-BOUND: due_state out of bounds")
	}
	if !utf8.ValidString(in.CommitmentPurpose) || len(in.CommitmentPurpose) < 1 || len(in.CommitmentPurpose) > 64 {
		return commitmentpolicy.ProjectionOutput{}, errors.New("F5-BOUND: commitment_purpose out of bounds")
	}
	if !utf8.ValidString(in.PermissionPurpose) || len(in.PermissionPurpose) < 1 || len(in.PermissionPurpose) > 64 {
		return commitmentpolicy.ProjectionOutput{}, errors.New("F5-BOUND: permission_purpose out of bounds")
	}
	if in.BudgetAvailable < 0 || in.BudgetCeiling < 0 {
		return commitmentpolicy.ProjectionOutput{
			Valid: false, Revoked: in.PermissionRevoked, Disposition: DispositionRefuse, Reason: "invalid_budget",
		}, nil
	}
	purposeOK := in.PermissionPurpose == in.CommitmentPurpose
	permitted := in.PermissionAllowed && !in.PermissionRevoked && purposeOK
	costOK := in.EstimatedCost > 0
	withinCeiling := costOK && in.EstimatedCost <= in.BudgetCeiling
	affordable := costOK && in.EstimatedCost <= in.BudgetAvailable
	if in.PermissionRevoked {
		return commitmentpolicy.ProjectionOutput{
			Valid: true, Affordable: affordable, WithinCeiling: withinCeiling, Permitted: false, Revoked: true,
			Disposition: DispositionRefuse, Reason: "permission_revoked",
		}, nil
	}
	if !permitted {
		reason := "permission_denied"
		if in.PermissionAllowed && !purposeOK {
			reason = "permission_purpose_mismatch"
		}
		return commitmentpolicy.ProjectionOutput{
			Valid: true, Affordable: affordable, WithinCeiling: withinCeiling, Permitted: false, Revoked: false,
			Disposition: DispositionRefuse, Reason: reason,
		}, nil
	}
	switch in.DueState {
	case "cancelled":
		return commitmentpolicy.ProjectionOutput{Valid: true, Affordable: affordable, WithinCeiling: withinCeiling, Permitted: true, Disposition: DispositionRefuse, Reason: "commitment_cancelled"}, nil
	case "satisfied":
		return commitmentpolicy.ProjectionOutput{Valid: true, Affordable: affordable, WithinCeiling: withinCeiling, Permitted: true, Disposition: DispositionRefuse, Reason: "commitment_satisfied"}, nil
	case "snoozed":
		return commitmentpolicy.ProjectionOutput{Valid: true, Affordable: affordable, WithinCeiling: withinCeiling, Permitted: true, Disposition: DispositionDefer, Reason: "commitment_snoozed"}, nil
	case "upcoming":
		return commitmentpolicy.ProjectionOutput{Valid: true, Affordable: affordable, WithinCeiling: withinCeiling, Permitted: true, Disposition: DispositionDefer, Reason: "not_yet_due"}, nil
	case "due":
		if !costOK {
			return commitmentpolicy.ProjectionOutput{Valid: true, Permitted: true, Disposition: DispositionRefuse, Reason: "invalid_cost"}, nil
		}
		if !withinCeiling {
			return commitmentpolicy.ProjectionOutput{Valid: true, Affordable: affordable, WithinCeiling: false, Permitted: true, Disposition: DispositionRefuse, Reason: "budget_ceiling_exceeded"}, nil
		}
		if !affordable {
			return commitmentpolicy.ProjectionOutput{Valid: true, Affordable: false, WithinCeiling: true, Permitted: true, Disposition: DispositionDefer, Reason: "budget_insufficient"}, nil
		}
		return commitmentpolicy.ProjectionOutput{Valid: true, Affordable: true, WithinCeiling: true, Permitted: true, Disposition: DispositionFollowup, Reason: "followup_due"}, nil
	default:
		return commitmentpolicy.ProjectionOutput{Valid: false, Affordable: affordable, WithinCeiling: withinCeiling, Permitted: true, Disposition: DispositionRefuse, Reason: "invalid_due_state"}, nil
	}
}

func nativeDecideCommitment(in commitmentpolicy.DecisionInput) (commitmentpolicy.DecisionOutput, error) {
	if !utf8.ValidString(in.Disposition) || len(in.Disposition) < 1 || len(in.Disposition) > 16 {
		return commitmentpolicy.DecisionOutput{}, errors.New("F5-BOUND: disposition out of bounds")
	}
	if !utf8.ValidString(in.Reason) || len(in.Reason) < 1 || len(in.Reason) > 64 {
		return commitmentpolicy.DecisionOutput{}, errors.New("F5-BOUND: reason out of bounds")
	}
	switch in.Disposition {
	case DispositionRefuse:
		return commitmentpolicy.DecisionOutput{Outcome: string(kernel.OutcomeDeny), Disposition: DispositionRefuse, Reason: in.Reason}, nil
	case DispositionDefer:
		return commitmentpolicy.DecisionOutput{Outcome: string(kernel.OutcomeValue), Disposition: DispositionDefer, Reason: in.Reason}, nil
	case DispositionFollowup:
		if in.EstimatedCost <= 0 {
			return commitmentpolicy.DecisionOutput{Outcome: string(kernel.OutcomeDeny), Disposition: DispositionRefuse, Reason: "invalid_cost"}, nil
		}
		if !in.IncludeSlots {
			return commitmentpolicy.DecisionOutput{Outcome: string(kernel.OutcomeValue), Disposition: DispositionFollowup, Reason: in.Reason}, nil
		}
		if in.SlotCeiling <= 0 || in.EstimatedCost > in.SlotCeiling {
			return commitmentpolicy.DecisionOutput{Outcome: string(kernel.OutcomeDeny), Disposition: DispositionRefuse, Reason: "budget_ceiling_exceeded"}, nil
		}
		return commitmentpolicy.DecisionOutput{Outcome: string(kernel.OutcomeValue), Disposition: DispositionFollowup, Reason: in.Reason, EmitSlot: true, SlotCost: in.EstimatedCost}, nil
	default:
		return commitmentpolicy.DecisionOutput{Outcome: string(kernel.OutcomeAbstain), Disposition: DispositionAbstain, Reason: "invalid_disposition"}, nil
	}
}

// BindCommitmentProgram compiles and binds the commitment graph program for engine.
func BindCommitmentProgram(
	engine CommitmentEngine,
	manifest mater.ProfileManifest,
	pins CommitmentPolicyPins,
	slotCeiling int64,
	includeSlots bool,
	graphLimits graph.Limits,
	passLimits kernel.PassLimits,
	onEval func(string),
) (*graph.Plan, kernel.Profile, *kernel.Program, error) {
	if graphLimits == (graph.Limits{}) {
		graphLimits = graph.DefaultLimits()
	}
	if passLimits == (kernel.PassLimits{}) {
		passLimits = DefaultCommitmentPassLimits(slotCeiling, includeSlots)
	}
	plan, err := CompileCommitmentPlan(engine, pins, slotCeiling, includeSlots, graphLimits)
	if err != nil {
		return nil, kernel.Profile{}, nil, err
	}
	prof, err := NewCommitmentProfile(manifest, pins, graphLimits, passLimits, includeSlots)
	if err != nil {
		return nil, kernel.Profile{}, nil, err
	}
	var bindings []kernel.Binding
	switch engine {
	case CommitmentEngineFari:
		bindings = CommitmentFariBindings(pins, slotCeiling, includeSlots, onEval)
	case CommitmentEngineGo:
		bindings = CommitmentGoBindings(pins, slotCeiling, includeSlots, onEval)
	default:
		return nil, kernel.Profile{}, nil, fmt.Errorf("ada: unknown commitment engine %q", engine)
	}
	prog, err := kernel.Bind(plan, prof, bindings)
	if err != nil {
		return nil, kernel.Profile{}, nil, err
	}
	return plan, prof, prog, nil
}
