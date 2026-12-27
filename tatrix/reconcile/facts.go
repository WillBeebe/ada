package reconcile

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/ada"
	tatrixadapter "github.com/WillBeebe/ada/adapters/tatrix"
	coretatrix "github.com/WillBeebe/ada/tatrix"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/trigger"
	"github.com/WillBeebe/mater"
)

const (
	intakePayloadVersion = "ada.tatrix.intake-obs/v1"
	actionIntakePayload  = "tatrix_observation_intake"
	actionManagedRollout = "nectere_managed_rollout"
	defaultClockSkewFmt  = time.RFC3339Nano
)

// ErrProductFilterRejected indicates an event carried a non-product source_kind
// and was excluded from Tatrix planning evidence.
var ErrProductFilterRejected = errors.New("tatrix-reconcile: excluded non-product source_kind")

// FactInput parameterizes a strict schema-validated Eventum experiment trigger fact.
type FactInput struct {
	Topic          string
	Source         string
	LocalKey       string
	CampaignID     string
	GraphRevision  int64
	RecordRef      string
	PayloadDigest  contract.Digest
	NodeID         string
	SourceKind     string
	SourceSeq      *int64
	RuntimeEpoch   *int64
	TerminalGen    *int64
	ImportedCount  *int64
	AvailableSlots *int64
	Action         string
	Paused         *bool
	Attempt        *int64
	Reason         string
	OccurredAt     time.Time
	Extra          map[string]any
}

// SourceEventID builds a deterministic, collision-resistant Eventum fact ID
// constrained to Eventum's strict identifier grammar (no ':', '/', or whitespace).
func SourceEventID(namespace, source, campaignID, localKey string) string {
	ns := strings.TrimSpace(namespace)
	if ns == "" {
		ns = trigger.DefaultNamespace
	}
	src := strings.TrimSpace(source)
	if src == "" {
		src = trigger.DefaultWakeSource
	}
	camp := strings.TrimSpace(campaignID)
	key := strings.TrimSpace(localKey)

	h := sha256.New()
	fmt.Fprintf(h, "ada.tatrix.source-id/v1\x00%s\x00%s\x00%s\x00%s", ns, src, camp, key)
	sum := hex.EncodeToString(h.Sum(nil))[:20]

	prefix := sanitizeEventumToken(key)
	if len(prefix) > 36 {
		prefix = prefix[:36]
	}
	if prefix == "" {
		prefix = "fact"
	}
	return prefix + "-" + sum
}

func sanitizeEventumToken(raw string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	s := strings.Trim(b.String(), "-._")
	if s == "" {
		return "ev"
	}
	return s
}

// ComputeFactDigest computes a canonical SHA-256 Eventum PayloadDigest over immutable
// structured scalar metadata (never containing raw trial data or JSON floats).
func ComputeFactDigest(in FactInput) contract.Digest {
	canonical := struct {
		Topic         string `json:"topic"`
		Source        string `json:"source"`
		LocalKey      string `json:"local_key"`
		CampaignID    string `json:"campaign_id"`
		GraphRevision int64  `json:"graph_revision"`
		RecordRef     string `json:"record_ref"`
		NodeID        string `json:"node_id,omitempty"`
		SourceKind    string `json:"source_kind,omitempty"`
		SourceSeq     *int64 `json:"source_seq,omitempty"`
		RuntimeEpoch  *int64 `json:"runtime_epoch,omitempty"`
		TerminalGen   *int64 `json:"terminal_gen,omitempty"`
		Action        string `json:"action,omitempty"`
		Paused        *bool  `json:"paused,omitempty"`
		Attempt       *int64 `json:"attempt,omitempty"`
		Reason        string `json:"reason,omitempty"`
	}{
		Topic:         in.Topic,
		Source:        in.Source,
		LocalKey:      in.LocalKey,
		CampaignID:    in.CampaignID,
		GraphRevision: in.GraphRevision,
		RecordRef:     in.RecordRef,
		NodeID:        in.NodeID,
		SourceKind:    in.SourceKind,
		SourceSeq:     in.SourceSeq,
		RuntimeEpoch:  in.RuntimeEpoch,
		TerminalGen:   in.TerminalGen,
		Action:        in.Action,
		Paused:        in.Paused,
		Attempt:       in.Attempt,
		Reason:        in.Reason,
	}
	raw, _ := json.Marshal(canonical)
	sum := sha256.Sum256(raw)
	return contract.Digest(hex.EncodeToString(sum[:]))
}

// BuildFact validates and projects FactInput into a strict Eventum eventum.event/v1
// envelope and trigger.ExperimentFact without raw trial payloads or floats.
func BuildFact(namespace string, in FactInput) (contract.Event, trigger.ExperimentFact, error) {
	if strings.TrimSpace(namespace) == "" {
		namespace = trigger.DefaultNamespace
	}
	if strings.TrimSpace(in.Source) == "" {
		return contract.Event{}, trigger.ExperimentFact{}, errors.New("tatrix-reconcile: fact source is required")
	}
	if strings.TrimSpace(in.CampaignID) == "" {
		return contract.Event{}, trigger.ExperimentFact{}, errors.New("tatrix-reconcile: campaign_id is required")
	}
	if strings.TrimSpace(in.LocalKey) == "" {
		return contract.Event{}, trigger.ExperimentFact{}, errors.New("tatrix-reconcile: local source key is required")
	}
	occ := in.OccurredAt.UTC()
	if occ.IsZero() {
		occ = time.Now().UTC()
	}
	dig := in.PayloadDigest
	if dig == "" {
		dig = ComputeFactDigest(in)
	}
	recRef := strings.TrimSpace(in.RecordRef)
	if recRef == "" {
		recRef = in.Source + "#" + in.LocalKey
	}
	id := SourceEventID(namespace, in.Source, in.CampaignID, in.LocalKey)
	var extra map[string]any
	if len(in.Extra) > 0 {
		extra = maps.Clone(in.Extra)
	}
	fact := trigger.ExperimentFact{
		Topic:          in.Topic,
		Namespace:      namespace,
		Source:         in.Source,
		ID:             id,
		Subject:        in.CampaignID,
		OccurredAt:     occ,
		CampaignID:     in.CampaignID,
		GraphRevision:  in.GraphRevision,
		RecordRef:      recRef,
		PayloadDigest:  dig,
		NodeID:         in.NodeID,
		SourceKind:     in.SourceKind,
		SourceSeq:      in.SourceSeq,
		RuntimeEpoch:   in.RuntimeEpoch,
		TerminalGen:    in.TerminalGen,
		ImportedCount:  in.ImportedCount,
		AvailableSlots: in.AvailableSlots,
		Action:         in.Action,
		Paused:         in.Paused,
		Attempt:        in.Attempt,
		Reason:         in.Reason,
		Extra:          extra,
	}
	ev, err := fact.Event()
	if err != nil {
		return contract.Event{}, trigger.ExperimentFact{}, err
	}
	return ev, fact, nil
}

// observationIntakeEnvelope stores structured JobObservations or filtered disposition
// inside Ada's existing DurableStore (obligation_state.json) so non-replayable sources
// are durably committed before acknowledgement while Eventum stores only compact metadata.
type observationIntakeEnvelope struct {
	Schema        string                      `json:"schema"`
	CampaignID    string                      `json:"campaign_id"`
	Source        string                      `json:"source"`
	LocalKey      string                      `json:"local_key"`
	SourceKind    string                      `json:"source_kind"`
	GraphRevision int64                       `json:"graph_revision"`
	RuntimeEpoch  int64                       `json:"runtime_epoch,omitempty"`
	NodeID        string                      `json:"node_id,omitempty"`
	Observations  []coretatrix.JobObservation `json:"observations,omitempty"`
}

func makeObservationIntakeSpec(scope mater.Scope, campaignID, source, localKey, sourceKind, nodeID string, rev, epoch int64, obs []coretatrix.JobObservation) (mater.RequestKey, mater.RequestBinding, ada.IntakeSpec, contract.Digest, error) {
	env := observationIntakeEnvelope{
		Schema:        intakePayloadVersion,
		CampaignID:    campaignID,
		Source:        source,
		LocalKey:      localKey,
		SourceKind:    sourceKind,
		GraphRevision: rev,
		RuntimeEpoch:  epoch,
		NodeID:        nodeID,
		Observations:  slices.Clone(obs),
	}
	payloadRaw, err := json.Marshal(env)
	if err != nil {
		return mater.RequestKey{}, mater.RequestBinding{}, ada.IntakeSpec{}, "", err
	}
	payloadStr := string(payloadRaw)
	sum := sha256.Sum256(payloadRaw)
	dig := contract.Digest(hex.EncodeToString(sum[:]))

	reqKey := mater.RequestKey{
		Scope:      scope,
		AuthSource: source,
		RequestID:  localKey,
	}
	binding := mater.RequestBinding{
		Destination:  "tatrix:" + campaignID,
		Conversation: campaignID,
		Purpose:      "experiment_evidence",
		BodyDigest:   string(dig),
	}
	slotName := firstNonEmpty(nodeID, "campaign") + ":" + localKey
	spec := ada.IntakeSpec{
		SlotName:    slotName,
		ActionKind:  actionIntakePayload,
		Payload:     payloadStr,
		MaxCost:     1,
		InputDigest: string(dig),
	}
	return reqKey, binding, spec, dig, nil
}

// FilterProductCompletion projects a structured Nectere CompletionEvent into
// an assignment-bound tatrix.JobObservation ONLY when source_kind == "product".
// Coding, eval, doc, empty, and unknown source kinds are excluded fail-closed.
func FilterProductCompletion(ev tatrixadapter.CompletionEvent, fallbackNodeID string, pinnedNodeByExp map[string]string, ledger *tatrixadapter.RolloutLedgerStore) (obs coretatrix.JobObservation, allowed bool, filteredKind string, epochMismatch bool) {
	if !tatrixadapter.IsAllowedProductSourceKind(ev.SourceKind) {
		kind := strings.ToLower(strings.TrimSpace(ev.SourceKind))
		if kind == "" {
			kind = "unknown"
		}
		return coretatrix.JobObservation{}, false, kind, false
	}
	if ev.PlanningEvent != nil && !*ev.PlanningEvent {
		return coretatrix.JobObservation{}, false, "non_planning", false
	}
	nodeID := resolveOriginalAssignedNode(ev, fallbackNodeID, pinnedNodeByExp, ledger)
	converted, ok := tatrixadapter.CompletionToObservation(ev, nodeID)
	if !ok {
		return coretatrix.JobObservation{}, false, "invalid_completion", false
	}
	if expID := strings.TrimSpace(ev.PrimaryExperimentID); expID != "" && ledger != nil && ev.RuntimeEpoch > 0 {
		if pinned := ledger.PinnedEpochForExperiment(expID); pinned > 0 && ev.RuntimeEpoch != pinned {
			epochMismatch = true
			if !slices.Contains(converted.MissingTelemetry, "runtime_epoch_mismatch") {
				converted.MissingTelemetry = append(converted.MissingTelemetry, "runtime_epoch_mismatch")
			}
		}
	}
	return converted, true, "", epochMismatch
}

func resolveOriginalAssignedNode(ev tatrixadapter.CompletionEvent, fallbackNodeID string, pinnedNodeByExp map[string]string, ledger *tatrixadapter.RolloutLedgerStore) string {
	expID := strings.TrimSpace(ev.PrimaryExperimentID)
	if expID != "" {
		if pinnedNodeByExp != nil {
			if n := strings.TrimSpace(pinnedNodeByExp[expID]); n != "" {
				return n
			}
		}
		if ledger != nil {
			if n := ledger.NodeForExperiment(expID); n != "" {
				return n
			}
		}
	}
	flagKey := strings.TrimSpace(ev.PrimaryFlagKey)
	if flagKey != "" && ledger != nil {
		if n := ledger.NodeForFlag(flagKey); n != "" {
			return n
		}
	}
	if expID != "" {
		return expID
	}
	return fallbackNodeID
}
