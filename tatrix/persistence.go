package tatrix

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
)

type persistentMeta struct {
	Version              int                        `json:"version"`
	Campaign             string                     `json:"campaign"`
	EvaluatorPin         string                     `json:"evaluator_pin"`
	SeedPin              string                     `json:"seed_pin"`
	ScopeSubject         string                     `json:"scope_subject"`
	TotalBudget          int64                      `json:"total_budget"`
	Revision             uint64                     `json:"revision"`
	Paused               bool                       `json:"paused,omitempty"`
	PauseWhy             string                     `json:"pause_why,omitempty"`
	Graph                Graph                      `json:"graph"`
	Policy               StandingAuthorization      `json:"policy"`
	LastEvalEvidence     map[string]uint64          `json:"last_eval_evidence,omitempty"`
	SpendUsedMillicents  uint64                     `json:"spend_used_millicents"`
	ReservedSpend        map[string]uint64          `json:"reserved_spend,omitempty"`
	DelegationStates     map[string]string          `json:"delegation_states,omitempty"`
	Observations         []JobObservation           `json:"observations,omitempty"`
	InputPinsByNode      map[string][]string        `json:"input_pins_by_node,omitempty"`
	EntryWhy             map[string]string          `json:"entry_why,omitempty"`
	EntryNextAction      map[string]string          `json:"entry_next_action,omitempty"`
	EntryCandidatePins   map[string]string          `json:"entry_candidate_pins,omitempty"`
	EntrySpend           map[string]uint64          `json:"entry_spend,omitempty"`
	SettledPostProcessed map[string]bool            `json:"settled_post_processed,omitempty"`
	RetiredNodes         map[string]string          `json:"retired_nodes,omitempty"`
	LastWakeRef          string                     `json:"last_wake_ref,omitempty"`
	NodeTraces           map[string]NodeTraceRecord `json:"node_traces,omitempty"`
}

// NodeTraceRecord records receipt-driven wake, source, revision, decision,
// operation, result, and rollback provenance for a Tatrix node inside tatrix_state.json.
type NodeTraceRecord struct {
	Source        string `json:"source,omitempty"`
	WakeRef       string `json:"wake_ref,omitempty"`
	Revision      uint64 `json:"revision,omitempty"`
	Decision      string `json:"decision,omitempty"`
	OperationID   string `json:"operation_id,omitempty"`
	ResultRef     string `json:"result_ref,omitempty"`
	ResultSummary string `json:"result_summary,omitempty"`
	RollbackRef   string `json:"rollback_ref,omitempty"`
}

const (
	metaFileName    = "tatrix_state.json"
	journalFileName = "tatrix_journal.jsonl"
)

func loadMeta(dir string) (persistentMeta, bool, error) {
	b, err := os.ReadFile(filepath.Join(dir, metaFileName))
	if err != nil {
		if os.IsNotExist(err) {
			return persistentMeta{}, false, nil
		}
		return persistentMeta{}, false, err
	}
	var m persistentMeta
	if err := json.Unmarshal(b, &m); err != nil {
		return persistentMeta{}, false, fmt.Errorf("tatrix: corrupt state metadata: %w", err)
	}
	ensureMetaMaps(&m)
	return m, true, nil
}

func ensureMetaMaps(m *persistentMeta) {
	if m.LastEvalEvidence == nil {
		m.LastEvalEvidence = map[string]uint64{}
	}
	if m.ReservedSpend == nil {
		m.ReservedSpend = map[string]uint64{}
	}
	if m.DelegationStates == nil {
		m.DelegationStates = map[string]string{}
	}
	if m.InputPinsByNode == nil {
		m.InputPinsByNode = map[string][]string{}
	}
	if m.EntryWhy == nil {
		m.EntryWhy = map[string]string{}
	}
	if m.EntryNextAction == nil {
		m.EntryNextAction = map[string]string{}
	}
	if m.EntryCandidatePins == nil {
		m.EntryCandidatePins = map[string]string{}
	}
	if m.EntrySpend == nil {
		m.EntrySpend = map[string]uint64{}
	}
	if m.SettledPostProcessed == nil {
		m.SettledPostProcessed = map[string]bool{}
	}
	if m.RetiredNodes == nil {
		m.RetiredNodes = map[string]string{}
	}
	if m.NodeTraces == nil {
		m.NodeTraces = map[string]NodeTraceRecord{}
	}
}

func saveMeta(dir string, m persistentMeta) error {
	return save(filepath.Join(dir, metaFileName), m)
}

func loadJournal(dir string) ([]JournalEvent, error) {
	f, err := os.Open(filepath.Join(dir, journalFileName))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	var events []JournalEvent
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var ev JournalEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			return nil, fmt.Errorf("tatrix: corrupt journal line: %w", err)
		}
		events = append(events, ev)
	}
	return events, sc.Err()
}

func appendJournal(dir string, events *[]JournalEvent, ev JournalEvent) error {
	ev.Seq = uint64(len(*events) + 1)
	b, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, journalFileName)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	*events = append(*events, ev)
	return nil
}

// Persist the evaluator's result before settling the Ada outbox. A crash in
// between is recoverable by operation ID without invoking the evaluator again.
type receiver struct {
	dir     string
	trial   Trial
	graph   *Graph
	node    Node
	request Request
}

func (r *receiver) DurableDeduplication() bool { return false }
func (r *receiver) path(op string) string      { return filepath.Join(r.dir, op+".json") }
func (r *receiver) read(op string) (Result, string, error) {
	var v Result
	b, err := os.ReadFile(r.path(op))
	if err != nil {
		return v, "", err
	}
	err = json.Unmarshal(b, &v)
	return v, mater.TupleDigest("tatrix.receipt/v1", op, string(b)), err
}
func (r *receiver) Lookup(_ context.Context, op string) (effect.Lookup, ada.DeliveryReceipt, error) {
	_, ref, err := r.read(op)
	if err != nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, err
	}
	return effect.Applied, ada.DeliveryReceipt{OperationID: op, Applied: true, ReceiptRef: ref, ActualCost: 1}, nil
}
func (r *receiver) Send(ctx context.Context, s ada.OutboxSlot) (ada.DeliveryReceipt, error) {
	if r.request.OperationID != s.OperationID || s.SlotName != r.node.ID {
		return ada.DeliveryReceipt{}, errors.New("unexpected trial operation")
	}
	v, err := r.trial(ctx, r.request)
	if err != nil {
		return ada.DeliveryReceipt{}, err
	}
	if _, _, err = classify(r.node, v); err != nil {
		return ada.DeliveryReceipt{}, err
	}
	if err = save(r.path(s.OperationID), v); err != nil {
		return ada.DeliveryReceipt{}, err
	}
	_, receipt, err := r.Lookup(ctx, s.OperationID)
	return receipt, err
}

func save(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".tatrix-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(append(b, '\n')); err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// SaveJSON atomically writes v as indented JSON with fsync and directory sync.
func SaveJSON(path string, v any) error {
	return save(path, v)
}

// LockDir acquires a non-blocking exclusive OS lock on dir.
func LockDir(dir string) (*os.File, error) {
	return lockDir(dir)
}
