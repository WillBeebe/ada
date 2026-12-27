// Package reconcile implements Ada Tatrix's receipt-driven reconciliation
// bridge between Eventum local trigger queues (eventum/trigger), standalone
// offline evaluators (adapters/localtrial), and managed Nectere rollouts
// (adapters/tatrix).
//
// It introduces no second decision database and no background polling daemon:
// every state transition reuses Eventum's SQLite trigger port, Ada's durable
// ObligationHost (obligation_state.json), Tatrix's campaign metadata, journal,
// and CAS staging index (tatrix_state.json, tatrix_journal.jsonl, cas/), and
// Nectere's durable feed cursor and rollout ledger (nectere_feed_cursor_*.json,
// nectere_rollout_ledger.json).
package reconcile
