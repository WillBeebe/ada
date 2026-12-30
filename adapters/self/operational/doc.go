// Package operational provides strictly read-only Ada Sui operational
// adapters over ada.DurableStore, ada.ObligationHost, mater/memory.Ledger,
// and eventum/reviewwatch.
//
// The read-only Nectere TurnLoop observer lives in
// github.com/WillBeebe/ada/adapters/self/operational/nectere.
//
// None of the adapters in this package expose dispatch, reserve, close, retry,
// or state-mutation methods.
package operational
