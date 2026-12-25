package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/mater/effect"
)

var (
	// ErrConflict indicates a state, epoch, assignment, or digest conflict (e.g. HTTP 409 / 412).
	ErrConflict = errors.New("delivery: conflict")
	// ErrTransient indicates a bounded retryable condition such as 429 or 503/504 before commitment ambiguity.
	ErrTransient = errors.New("delivery: transient failure")
	// ErrPermanent indicates a non-retryable permanent rejection or missing target.
	ErrPermanent = errors.New("delivery: permanent failure")
	// ErrUnsupported indicates an unsupported capability or HTTP 501.
	ErrUnsupported = errors.New("delivery: unsupported")
	// ErrNotFound indicates the target record or endpoint does not exist (HTTP 404).
	ErrNotFound = errors.New("delivery: not found")
	// ErrUnknownOutcome indicates a repair/delivery result carried an unknown or unrecognized outcome.
	ErrUnknownOutcome = errors.New("delivery: unknown repair outcome")
	// ErrDigestMismatch indicates a returned canonical/receipt digest conflicted with expectation.
	ErrDigestMismatch = errors.New("delivery: canonical digest mismatch")
	// ErrInvalidPayload indicates malformed or incomplete outbox slot input.
	ErrInvalidPayload = errors.New("delivery: invalid payload")
	// ErrContextCanceled wraps context cancellation/deadline expiration.
	ErrContextCanceled = errors.New("delivery: context canceled")
)

// StatusClass normalizes HTTP status codes and Eventum contract ErrorKinds into coarse delivery buckets.
type StatusClass string

const (
	StatusOK           StatusClass = "ok"
	StatusInvalid      StatusClass = "invalid"
	StatusUnauthorized StatusClass = "unauthorized"
	StatusForbidden    StatusClass = "forbidden"
	StatusNotFound     StatusClass = "not_found"
	StatusConflict     StatusClass = "conflict"
	StatusTooLarge     StatusClass = "too_large"
	StatusTransient    StatusClass = "transient"
	StatusUnsupported  StatusClass = "unsupported"
	StatusServerError  StatusClass = "server_error"
	StatusUnknown      StatusClass = "unknown"
)

// HTTPErrorEnvelope mirrors the Eventum Watch & Repair HTTP error JSON structure.
type HTTPErrorEnvelope struct {
	Error  string              `json:"error"`
	Kind   contract.ErrorKind  `json:"kind,omitempty"`
	Reason contract.ReasonCode `json:"reason,omitempty"`
}

// ClassifyHTTPStatus maps an HTTP response status code to a StatusClass.
// HTTP 500 maps to StatusServerError (not automatically StatusTransient) so ambiguous post-send
// server errors fail closed rather than triggering blind unsafe retries.
func ClassifyHTTPStatus(status int) StatusClass {
	switch {
	case status >= http.StatusOK && status < http.StatusMultipleChoices:
		return StatusOK
	case status == http.StatusUnauthorized:
		return StatusUnauthorized
	case status == http.StatusForbidden:
		return StatusForbidden
	case status == http.StatusNotFound:
		return StatusNotFound
	case status == http.StatusConflict || status == http.StatusPreconditionFailed:
		return StatusConflict
	case status == http.StatusRequestEntityTooLarge:
		return StatusTooLarge
	case status == http.StatusBadRequest || status == http.StatusUnprocessableEntity:
		return StatusInvalid
	case status == http.StatusRequestTimeout ||
		status == http.StatusTooEarly ||
		status == http.StatusTooManyRequests ||
		status == http.StatusBadGateway ||
		status == http.StatusServiceUnavailable ||
		status == http.StatusGatewayTimeout:
		return StatusTransient
	case status == http.StatusNotImplemented:
		return StatusUnsupported
	case status >= http.StatusInternalServerError && status < 600:
		return StatusServerError
	default:
		return StatusUnknown
	}
}

// IsRetryableStatus reports whether status belongs to StatusTransient.
func IsRetryableStatus(status int) bool {
	return ClassifyHTTPStatus(status) == StatusTransient
}

// ClassifyErrorKind maps an Eventum contract.ErrorKind to StatusClass.
func ClassifyErrorKind(kind contract.ErrorKind) StatusClass {
	switch kind {
	case contract.ErrKindInvalid:
		return StatusInvalid
	case contract.ErrKindDenied:
		return StatusForbidden
	case contract.ErrKindConflict:
		return StatusConflict
	case contract.ErrKindPermanent:
		return StatusInvalid
	case contract.ErrKindUnsupported:
		return StatusUnsupported
	case contract.ErrKindTransient, contract.ErrKindNotStarted:
		return StatusTransient
	default:
		return StatusUnknown
	}
}

// HTTPStatusForError selects an appropriate HTTP status code from package sentinels and Eventum contract errors.
func HTTPStatusForError(err error) int {
	if err == nil {
		return http.StatusOK
	}
	switch {
	case errors.Is(err, ErrUnauthorized):
		return http.StatusUnauthorized
	case errors.Is(err, ErrForbidden):
		return http.StatusForbidden
	case errors.Is(err, ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, ErrConflict) || errors.Is(err, ErrDigestMismatch):
		return http.StatusConflict
	case errors.Is(err, ErrPayloadTooLarge) || errors.Is(err, ErrResponseTooLarge):
		return http.StatusRequestEntityTooLarge
	case errors.Is(err, ErrMalformedJSON) || errors.Is(err, ErrTrailingJSONData) || errors.Is(err, ErrInvalidPayload) || errors.Is(err, ErrInvalidURL) || errors.Is(err, ErrInsecureRemoteURL):
		return http.StatusBadRequest
	case errors.Is(err, ErrUnsupported):
		return http.StatusNotImplemented
	case errors.Is(err, ErrTransient):
		return http.StatusServiceUnavailable
	}
	switch contract.ErrorKindOf(err) {
	case contract.ErrKindDenied:
		return http.StatusForbidden
	case contract.ErrKindInvalid:
		return http.StatusBadRequest
	case contract.ErrKindConflict:
		return http.StatusConflict
	case contract.ErrKindUnsupported:
		return http.StatusNotImplemented
	case contract.ErrKindPermanent:
		if contract.IsReason(err, contract.ReasonNotFound) {
			return http.StatusNotFound
		}
		return http.StatusUnprocessableEntity
	case contract.ErrKindTransient:
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

// ClassifyHTTPResponseError converts a non-2xx HTTP status and optional JSON error envelope
// into a *contract.Error wrapping the matching delivery sentinel error.
func ClassifyHTTPResponseError(status int, rawBody []byte) error {
	if status >= http.StatusOK && status < http.StatusMultipleChoices {
		return nil
	}
	var env HTTPErrorEnvelope
	if len(rawBody) > 0 && len(rawBody) <= int(DefaultMaxPayloadBytes) {
		_ = json.Unmarshal(rawBody, &env)
	}
	msg := strings.TrimSpace(env.Error)
	if msg == "" {
		msg = fmt.Sprintf("HTTP status %d", status)
	}
	cls := ClassifyHTTPStatus(status)
	switch cls {
	case StatusUnauthorized:
		return contract.WrapError(contract.ErrKindDenied, nonEmptyReason(env.Reason, contract.ReasonUnauthorized), msg, ErrUnauthorized)
	case StatusForbidden:
		return contract.WrapError(contract.ErrKindDenied, nonEmptyReason(env.Reason, contract.ReasonUnauthorized), msg, ErrForbidden)
	case StatusNotFound:
		return contract.WrapError(contract.ErrKindPermanent, nonEmptyReason(env.Reason, contract.ReasonNotFound), msg, ErrNotFound)
	case StatusConflict:
		return contract.WrapError(contract.ErrKindConflict, nonEmptyReason(env.Reason, contract.ReasonReceiptMismatch), msg, ErrConflict)
	case StatusTooLarge:
		return contract.WrapError(contract.ErrKindInvalid, nonEmptyReason(env.Reason, contract.ReasonEnvelopeTooLarge), msg, ErrPayloadTooLarge)
	case StatusInvalid:
		return contract.WrapError(contract.ErrKindInvalid, nonEmptyReason(env.Reason, contract.ReasonInvalidID), msg, ErrInvalidPayload)
	case StatusUnsupported:
		return contract.WrapError(contract.ErrKindUnsupported, nonEmptyReason(env.Reason, contract.ReasonCapabilityMissing), msg, ErrUnsupported)
	case StatusTransient:
		return contract.WrapError(contract.ErrKindTransient, nonEmptyReason(env.Reason, contract.ReasonDispatchUnknown), msg, ErrTransient)
	default:
		return contract.WrapError(contract.ErrKindUnknown, nonEmptyReason(env.Reason, contract.ReasonDispatchUnknown), msg, ErrUnknownOutcome)
	}
}

func contractErrorKind(err error) contract.ErrorKind {
	if err == nil {
		return ""
	}
	var ce *contract.Error
	if errors.As(err, &ce) && ce.Kind.Valid() {
		return ce.Kind
	}
	switch {
	case errors.Is(err, ErrUnauthorized), errors.Is(err, ErrForbidden):
		return contract.ErrKindDenied
	case errors.Is(err, ErrConflict), errors.Is(err, ErrDigestMismatch):
		return contract.ErrKindConflict
	case errors.Is(err, ErrNotFound):
		return contract.ErrKindPermanent
	case errors.Is(err, ErrPayloadTooLarge), errors.Is(err, ErrMalformedJSON), errors.Is(err, ErrTrailingJSONData), errors.Is(err, ErrInvalidPayload):
		return contract.ErrKindInvalid
	case errors.Is(err, ErrUnsupported):
		return contract.ErrKindUnsupported
	case errors.Is(err, ErrTransient):
		return contract.ErrKindTransient
	default:
		return contract.ErrKindUnknown
	}
}

func contractReason(err error) contract.ReasonCode {
	if r := contract.ReasonOf(err); r != contract.ReasonNone {
		return r
	}
	switch {
	case errors.Is(err, ErrUnauthorized), errors.Is(err, ErrForbidden):
		return contract.ReasonUnauthorized
	case errors.Is(err, ErrDigestMismatch):
		return contract.ReasonReceiptMismatch
	case errors.Is(err, ErrConflict):
		return contract.ReasonEventConflict
	case errors.Is(err, ErrNotFound):
		return contract.ReasonNotFound
	case errors.Is(err, ErrPayloadTooLarge), errors.Is(err, ErrResponseTooLarge):
		return contract.ReasonEnvelopeTooLarge
	case errors.Is(err, ErrTrailingJSONData):
		return contract.ReasonTrailingData
	case errors.Is(err, ErrMalformedJSON):
		return contract.ReasonInvalidJSON
	case errors.Is(err, ErrInvalidPayload):
		return contract.ReasonInvalidID
	case errors.Is(err, ErrTransient):
		return contract.ReasonDispatchUnknown
	case errors.Is(err, context.Canceled):
		return contract.ReasonCancelled
	case errors.Is(err, context.DeadlineExceeded):
		return contract.ReasonDeadlineExceeded
	default:
		return contract.ReasonNone
	}
}

func nonEmptyReason(got, fallback contract.ReasonCode) contract.ReasonCode {
	if got != contract.ReasonNone {
		return got
	}
	return fallback
}

// IsConflictError reports whether err represents a state or digest conflict.
func IsConflictError(err error) bool {
	return errors.Is(err, ErrConflict) || errors.Is(err, ErrDigestMismatch) || contract.IsKind(err, contract.ErrKindConflict)
}

// IsAuthError reports whether err represents missing/invalid auth or insufficient permissions.
func IsAuthError(err error) bool {
	return errors.Is(err, ErrUnauthorized) || errors.Is(err, ErrForbidden) || contract.IsKind(err, contract.ErrKindDenied)
}

// IsTransientError reports whether err is retryable without context cancellation.
func IsTransientError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, ErrContextCanceled) {
		return false
	}
	return errors.Is(err, ErrTransient) || contract.IsKind(err, contract.ErrKindTransient)
}

// OutcomeKind captures the validated, non-unknown RepairOutcome bucket while allowing adapters
// to map Blocked into their own native pending vs rejected receipt representation.
type OutcomeKind string

const (
	OutcomeApplied       OutcomeKind = "applied"
	OutcomeAlreadyFilled OutcomeKind = "already_filled"
	OutcomeSuperseded    OutcomeKind = "superseded"
	OutcomeBlocked       OutcomeKind = "blocked"
)

// RepairClassification is the verified, fail-closed interpretation of RepairPendingSlotResult.
type RepairClassification struct {
	Outcome     evnectere.RepairOutcome
	Kind        OutcomeKind
	Settled     bool
	Rejected    bool
	Blocked     bool
	DigestToken string
}

// ClassifyRepairOutcome validates canonical digest agreement and fails closed on
// RepairUnknown or any unrecognized RepairOutcome.
func ClassifyRepairOutcome(res evnectere.RepairPendingSlotResult, expectedCanonicalDigest string) (RepairClassification, error) {
	expected := strings.TrimSpace(expectedCanonicalDigest)
	gotDigest := strings.TrimSpace(res.CanonicalDigest)
	if expected != "" && gotDigest != "" && gotDigest != expected {
		return RepairClassification{Outcome: res.Outcome},
			fmt.Errorf("%w: %w: got %q want %q", ErrConflict, ErrDigestMismatch, gotDigest, expected)
	}
	token := firstNonEmpty(
		strings.TrimSpace(res.ReceiptDigest),
		gotDigest,
		strings.TrimSpace(res.EffectKey),
	)
	switch res.Outcome {
	case evnectere.RepairApplied:
		return RepairClassification{
			Outcome:     res.Outcome,
			Kind:        OutcomeApplied,
			Settled:     true,
			DigestToken: token,
		}, nil
	case evnectere.RepairAlreadyFilled:
		return RepairClassification{
			Outcome:     res.Outcome,
			Kind:        OutcomeAlreadyFilled,
			Settled:     true,
			DigestToken: token,
		}, nil
	case evnectere.RepairSuperseded:
		return RepairClassification{
			Outcome:     res.Outcome,
			Kind:        OutcomeSuperseded,
			Rejected:    true,
			DigestToken: token,
		}, nil
	case evnectere.RepairBlocked:
		return RepairClassification{
			Outcome:     res.Outcome,
			Kind:        OutcomeBlocked,
			Blocked:     true,
			DigestToken: token,
		}, nil
	case evnectere.RepairUnknown, "":
		return RepairClassification{Outcome: res.Outcome},
			fmt.Errorf("%w: %q", ErrUnknownOutcome, res.Outcome)
	default:
		return RepairClassification{Outcome: res.Outcome},
			fmt.Errorf("%w: unrecognized repair outcome %q", ErrUnknownOutcome, res.Outcome)
	}
}

// OutcomeToLookup translates a verified RepairClassification into a Mater effect.Lookup disposition.
func OutcomeToLookup(cls RepairClassification, blockedAsPending bool) effect.Lookup {
	switch cls.Kind {
	case OutcomeApplied, OutcomeAlreadyFilled:
		return effect.Applied
	case OutcomeSuperseded:
		return effect.Rejected
	case OutcomeBlocked:
		if blockedAsPending {
			return effect.Pending
		}
		return effect.Rejected
	default:
		return effect.Uncertain
	}
}
