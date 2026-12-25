package delivery

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
)

// DefaultMaxPayloadBytes bounds adapter payload and HTTP JSON reads when callers do not specify a custom limit.
const DefaultMaxPayloadBytes int64 = 1 << 20

var (
	// ErrPayloadTooLarge indicates an input or encoded JSON payload exceeded MaxBytes.
	ErrPayloadTooLarge = errors.New("delivery: payload exceeds max bytes")
	// ErrMalformedJSON indicates empty, truncated, syntactically invalid, null, or field-rejected JSON.
	ErrMalformedJSON = errors.New("delivery: malformed JSON")
	// ErrTrailingJSONData indicates extra tokens or bytes followed a valid top-level JSON value.
	ErrTrailingJSONData = errors.New("delivery: trailing data after JSON value")
)

// DecodeOptions configures bounded JSON decoding.
type DecodeOptions struct {
	MaxBytes              int64
	DisallowUnknownFields bool
	UseNumber             bool
	RejectNull            bool
}

func resolveMaxBytes(maxBytes int64) int64 {
	if maxBytes <= 0 {
		return DefaultMaxPayloadBytes
	}
	return maxBytes
}

// ReadBoundedBytes reads at most maxBytes from r, returning ErrPayloadTooLarge if more bytes remain.
func ReadBoundedBytes(r io.Reader, maxBytes int64) ([]byte, error) {
	if r == nil {
		return nil, errors.New("delivery: nil reader")
	}
	limit := resolveMaxBytes(maxBytes)
	readLimit := limit + 1
	if limit == math.MaxInt64 {
		readLimit = math.MaxInt64
	}
	raw, err := io.ReadAll(io.LimitReader(r, readLimit))
	if err != nil {
		return nil, fmt.Errorf("delivery: read bounded payload: %w", err)
	}
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("%w: exceeds %d bytes", ErrPayloadTooLarge, limit)
	}
	if limit == math.MaxInt64 && int64(len(raw)) == math.MaxInt64 {
		var probe [1]byte
		n, probeErr := r.Read(probe[:])
		if n > 0 {
			return nil, fmt.Errorf("%w: exceeds %d bytes", ErrPayloadTooLarge, limit)
		}
		if probeErr != nil && !errors.Is(probeErr, io.EOF) {
			return nil, fmt.Errorf("delivery: read bounded payload: %w", probeErr)
		}
	}
	return raw, nil
}

// DecodeBoundedJSONBytes decodes a single JSON value from raw into dst, enforcing MaxBytes and no trailing tokens.
func DecodeBoundedJSONBytes(raw []byte, dst any, opts DecodeOptions) error {
	if dst == nil {
		return fmt.Errorf("%w: nil decode target", ErrMalformedJSON)
	}
	limit := resolveMaxBytes(opts.MaxBytes)
	if int64(len(raw)) > limit {
		return fmt.Errorf("%w: %d > %d bytes", ErrPayloadTooLarge, len(raw), limit)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return fmt.Errorf("%w: empty JSON payload", ErrMalformedJSON)
	}
	if opts.RejectNull && bytes.Equal(trimmed, []byte("null")) {
		return fmt.Errorf("%w: null JSON payload disallowed", ErrMalformedJSON)
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	if opts.DisallowUnknownFields {
		dec.DisallowUnknownFields()
	}
	if opts.UseNumber {
		dec.UseNumber()
	}
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: %v", ErrMalformedJSON, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return fmt.Errorf("%w: unexpected second JSON value", ErrTrailingJSONData)
		}
		return fmt.Errorf("%w: %w: %v", ErrTrailingJSONData, ErrMalformedJSON, err)
	}
	return nil
}

// DecodeBoundedJSON reads up to opts.MaxBytes from r and decodes one JSON value into dst.
func DecodeBoundedJSON(r io.Reader, dst any, opts DecodeOptions) error {
	raw, err := ReadBoundedBytes(r, opts.MaxBytes)
	if err != nil {
		return err
	}
	return DecodeBoundedJSONBytes(raw, dst, opts)
}

// DecodeJSONObjectPrefix decodes raw into dst strictly when trimmed raw begins with "{".
// Non-JSON legacy strings return (false, nil), preserving optional plain-text payloads.
func DecodeJSONObjectPrefix(raw string, dst any, opts DecodeOptions) (bool, error) {
	trimmed := strings.TrimSpace(raw)
	if !strings.HasPrefix(trimmed, "{") {
		return false, nil
	}
	opts.RejectNull = true
	if err := DecodeBoundedJSONBytes([]byte(trimmed), dst, opts); err != nil {
		return true, err
	}
	return true, nil
}

// EncodeBoundedJSON marshals v to JSON and ensures the output does not exceed maxBytes.
func EncodeBoundedJSON(v any, maxBytes int64) ([]byte, error) {
	limit := resolveMaxBytes(maxBytes)
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("delivery: marshal JSON: %w", err)
	}
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("%w: encoded %d > %d bytes", ErrPayloadTooLarge, len(raw), limit)
	}
	return raw, nil
}

// WriteJSON encodes v with EncodeBoundedJSON before writing status and JSON headers/body.
func WriteJSON(w http.ResponseWriter, status int, v any, maxBytes int64) error {
	if w == nil {
		return errors.New("delivery: nil http.ResponseWriter")
	}
	raw, err := EncodeBoundedJSON(v, maxBytes)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, err = w.Write(raw)
	return err
}

// WriteErrorJSON serializes err as an HTTPErrorEnvelope and writes it with the given HTTP status.
func WriteErrorJSON(w http.ResponseWriter, status int, err error) error {
	msg := "delivery error"
	if err != nil {
		msg = err.Error()
	}
	env := HTTPErrorEnvelope{
		Error:  msg,
		Kind:   contractErrorKind(err),
		Reason: contractReason(err),
	}
	return WriteJSON(w, status, env, DefaultMaxPayloadBytes)
}
