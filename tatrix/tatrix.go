// Package tatrix runs bounded, local experiment DAGs on Ada's obligation outbox.
// It provides compiled Fari 5 standing authorization, event-driven every-job
// feedback & Cogitamus evolution, isolated coding-agent delegation verification,
// CAS candidate pinning, selective rollback, and receipt-rebuilt value ledgers.
package tatrix

import "context"

//go:generate sh -c "cd internal/gate && faric app -experimental-app -profile go -target go_lib -package gate -o - gate.fari > gate_gen.go"

// Run drains eligible work for graph g on dir using the compiled Fari 5 gate
// and Ada's crash-recoverable obligation outbox. Existing dirs reopen deterministically.
func Run(ctx context.Context, dir string, g Graph, evaluatorPin string, trial Trial) (Report, error) {
	return RunWithOptions(ctx, dir, g, evaluatorPin, trial)
}
