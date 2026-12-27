// Package localstore implements a crash-safe single-host disk and in-memory
// storage adapter for Ada Sui (self.ObjectStore, self.HeadStore, and
// self.SubjectCoordinator) reusing github.com/WillBeebe/mater/durable.
package localstore

import (
	"errors"
	"fmt"

	"github.com/WillBeebe/ada/self"
)

// Sentinel errors returned wrapped inside *self.SuiError for deterministic checks.
var (
	ErrClosed             = errors.New("localstore: store closed")
	ErrLockHeld           = errors.New("localstore: exclusive store lock already held")
	ErrLockUnsupported    = errors.New("localstore: exclusive file locking unsupported on this platform")
	ErrSymlink            = errors.New("localstore: symlink rejected")
	ErrQuarantined        = errors.New("localstore: store quarantined pending reconciliation or recovery")
	ErrDigestMismatch     = errors.New("localstore: SHA-256 digest mismatch or truncated object")
	ErrIntentConflict     = errors.New("localstore: publication intent conflicts with existing operation binding")
	ErrPostCommitAckLoss  = errors.New("localstore: post-commit acknowledgement lost")
	ErrTombstoned         = errors.New("localstore: target is tombstoned")
	ErrRevoked            = errors.New("localstore: target is revoked")
	ErrNoRetentionPolicy  = errors.New("localstore: no retention policy configured for persistent audience content")
	ErrLeaseNotFound      = errors.New("localstore: reader lease not found")
	ErrLeaseExpired       = errors.New("localstore: reader lease expired")
	ErrGenerationNotFound = errors.New("localstore: generation manifest not found")
	ErrProtectedByActive  = errors.New("localstore: target protected by active head, lease, or pending intent")
)

func wrapSuiErr(code self.DiagnosticCode, msg string, causes ...error) error {
	var nonNil []error
	for _, c := range causes {
		if c != nil {
			nonNil = append(nonNil, c)
		}
	}
	var cause error
	switch len(nonNil) {
	case 0:
		cause = nil
	case 1:
		cause = nonNil[0]
	default:
		cause = errors.Join(nonNil...)
	}
	return self.NewError(code, msg, cause)
}

func wrapScopedErr(code self.DiagnosticCode, scopeRef, msg string, causes ...error) error {
	var nonNil []error
	for _, c := range causes {
		if c != nil {
			nonNil = append(nonNil, c)
		}
	}
	var cause error
	switch len(nonNil) {
	case 0:
		cause = nil
	case 1:
		cause = nonNil[0]
	default:
		cause = errors.Join(nonNil...)
	}
	return self.NewScopedError(code, scopeRef, msg, cause)
}

func invalidErr(msg string, causes ...error) error {
	return wrapSuiErr(self.DiagIncompatible, msg, append(causes, self.ErrInvalid)...)
}

func corruptErr(msg string, causes ...error) error {
	return wrapSuiErr(self.DiagCorrupt, msg, append(causes, self.ErrCorrupt)...)
}

func staleErr(msg string, causes ...error) error {
	return wrapSuiErr(self.DiagStaleOwner, msg, append(causes, self.ErrStaleOwner)...)
}

func conflictErr(msg string, causes ...error) error {
	return wrapSuiErr(self.DiagConflict, msg, append(causes, self.ErrConflict)...)
}

func uncertainErr(msg string, causes ...error) error {
	return wrapSuiErr(self.DiagOutcomeUncertain, msg, causes...)
}

func unavailableErr(msg string, causes ...error) error {
	return wrapSuiErr(self.DiagUnavailable, msg, append(causes, self.ErrUnavailable)...)
}

func fmtErr(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("localstore: %s: %w", op, err)
}
