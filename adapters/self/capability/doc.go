// Package capability provides strictly read-only Sui adapters translating host
// capability/tool inventories, dated Fabrica-style capacity observations, and
// terminal evaluation outcome records into validated self capability inputs.
//
// This adapter never dispatches work, never mutates host inventory or budgets,
// never issues permits, and always keeps Permission fixed to
// self.PermissionRecheckRequired.
package capability
