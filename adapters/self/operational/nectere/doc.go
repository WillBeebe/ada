// Package nectere provides a strictly read-only Ada Sui observer over
// Nectere's public TurnLoop read interfaces (*turnloopapi.OutboxStore).
//
// None of the types in this package expose dispatch, reserve, close, retry,
// Lookup-and-heal, authorization, or state-mutation methods.
package nectere
