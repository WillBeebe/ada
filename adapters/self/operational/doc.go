// Package operational provides strictly read-only Ada Sui operational
// adapters over ada.DurableStore, ada.ObligationHost, mater/memory.Ledger,
// eventum/reviewwatch, and nectere/turnloopapi.
//
// None of the adapters in this package expose dispatch, reserve, close, retry,
// or state-mutation methods.
package operational
