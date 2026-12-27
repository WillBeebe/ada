// Package encoding implements a pure-stdlib RFC 8785 (JCS) canonical UTF-8
// JSON encoder, strict decoder, and domain-separated SHA-256 digest helper for
// Ada Sui.
//
// Canonicalization guarantees:
//   - Valid UTF-8 only (lone UTF-16 surrogate escapes like \ud800 are rejected).
//   - Object keys sorted lexicographically by UTF-16 code units (RFC 8785 §3.2.3).
//   - Minimal string escaping (RFC 8785 §3.2.2.2): no HTML escaping of <, >, &,
//     no escaping of '/', short escapes for \b \f \n \r \t, lowercase \u00xx for
//     remaining U+0000..U+001F control characters.
//   - -0 normalizes to 0; floats (float32/float64, NaN, Inf, fractional/exponent
//     JSON numbers) are rejected under strict default options (CanonicalizeValue
//     always rejects Go float32/float64, matching eventum/contract; when
//     CanonicalizeJSONWithOptions is called with RejectFloats=false, finite
//     numbers use RFC 8785 §3.2.2.3 / ECMA-262 formatting); integers must fit
//     within the exact IEEE-754 safe range [-(2^53-1), 2^53-1] when RequireSafeInt
//     is set (use string-encoded 64-bit counters and fixed-point decimals).
//   - Duplicate object keys, unknown or wrong-case struct JSON tags, wrong
//     fixed-length array counts, trailing data, and nesting/byte limits fail closed.
package encoding

import (
	"bytes"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"
)

// Frozen canonical encoding bounds.
const (
	DefaultMaxBytes = 4 << 20              // 4 MiB
	DefaultMaxDepth = 64                   // matches self.MaxJSONNestingDepth
	MaxSafeInt      = (int64(1) << 53) - 1 // 9007199254740991
	MinSafeInt      = -MaxSafeInt          // -9007199254740991
	DigestPrefix    = "sha256:"
)

// Options controls strict JSON validation and canonicalization limits.
type Options struct {
	MaxBytes            int
	MaxDepth            int
	RejectFloats        bool
	RequireSafeInt      bool
	RejectDuplicateKeys bool
}

// DefaultOptions returns the strict RFC 8785 v1 options matching
// eventum/contract strictness (with DefaultMaxDepth = 64 for Sui objects).
func DefaultOptions() Options {
	return Options{
		MaxBytes:            DefaultMaxBytes,
		MaxDepth:            DefaultMaxDepth,
		RejectFloats:        true,
		RequireSafeInt:      true,
		RejectDuplicateKeys: true,
	}
}

var (
	timeType            = reflect.TypeFor[time.Time]()
	rawMessageType      = reflect.TypeFor[json.RawMessage]()
	jsonNumberType      = reflect.TypeFor[json.Number]()
	jsonMarshalerType   = reflect.TypeFor[json.Marshaler]()
	jsonUnmarshalerType = reflect.TypeFor[json.Unmarshaler]()
	textUnmarshalerType = reflect.TypeFor[encoding.TextUnmarshaler]()
)

// CanonicalizeJSON validates raw JSON bytes under DefaultOptions and emits RFC
// 8785 (JCS) canonical UTF-8 JSON bytes.
func CanonicalizeJSON(raw []byte) ([]byte, error) {
	return CanonicalizeJSONWithOptions(raw, DefaultOptions())
}

// CanonicalizeJSONWithOptions validates raw JSON bytes under opts and emits
// RFC 8785 (JCS) canonical UTF-8 JSON bytes.
func CanonicalizeJSONWithOptions(raw []byte, opts Options) ([]byte, error) {
	if err := checkRawPreamble(raw, opts); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	val, err := parseStrictValue(dec, 0, opts)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("encoding: trailing data after JSON value")
	}
	var buf bytes.Buffer
	buf.Grow(len(raw))
	if err := emitCanonicalValue(&buf, val); err != nil {
		return nil, err
	}
	if opts.MaxBytes > 0 && buf.Len() > opts.MaxBytes {
		return nil, fmt.Errorf("encoding: canonical output %d exceeds max %d bytes", buf.Len(), opts.MaxBytes)
	}
	return buf.Bytes(), nil
}

// CanonicalizeValue converts a Go value into RFC 8785 (JCS) canonical UTF-8
// JSON bytes using DefaultOptions.
func CanonicalizeValue(v any) ([]byte, error) {
	return CanonicalizeValueWithOptions(v, DefaultOptions())
}

// CanonicalizeValueWithOptions converts a Go value into RFC 8785 (JCS)
// canonical UTF-8 JSON bytes using opts.
func CanonicalizeValueWithOptions(v any, opts Options) ([]byte, error) {
	var raw bytes.Buffer
	if err := reflectToRawJSON(&raw, reflect.ValueOf(v), 0, opts); err != nil {
		return nil, err
	}
	return CanonicalizeJSONWithOptions(raw.Bytes(), opts)
}

// DomainDigest computes the domain-separated SHA-256 digest formatted as
// "sha256:<64-lower-hex>" over the canonical RFC 8785 JSON array
// [domain, version, value].
func DomainDigest(domain string, version uint32, value any) (string, error) {
	if domain == "" || !utf8.ValidString(domain) {
		return "", errors.New("encoding: domain must be non-empty valid UTF-8")
	}
	canon, err := CanonicalizeValue([]any{domain, version, value})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canon)
	return DigestPrefix + hex.EncodeToString(sum[:]), nil
}

// DecodeStrict strictly validates raw JSON under DefaultOptions and decodes it
// into non-nil pointer dst, enforcing exact case-sensitive JSON tags, exact
// fixed-length array counts, no duplicate keys, no floats, safe integers, valid
// UTF-8, no lone surrogates, and no trailing data prior to binding.
func DecodeStrict(raw []byte, dst any) error {
	return DecodeStrictWithOptions(raw, dst, DefaultOptions())
}

// DecodeStrictWithOptions behaves like DecodeStrict using explicit opts.
func DecodeStrictWithOptions(raw []byte, dst any, opts Options) error {
	rv := reflect.ValueOf(dst)
	if !rv.IsValid() || rv.Kind() != reflect.Pointer || rv.IsNil() {
		return errors.New("encoding: destination must be a non-nil pointer")
	}
	canon, err := CanonicalizeJSONWithOptions(raw, opts)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(canon))
	dec.UseNumber()
	if err := validateTyped(dec, 0, opts.MaxDepth, rv.Type().Elem(), false); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("encoding: trailing data after JSON value")
	}
	bind := json.NewDecoder(bytes.NewReader(canon))
	bind.DisallowUnknownFields()
	if err := bind.Decode(dst); err != nil {
		return fmt.Errorf("encoding: decode: %w", err)
	}
	var extra any
	if err := bind.Decode(&extra); err != io.EOF {
		return errors.New("encoding: trailing data after JSON value")
	}
	return nil
}

type canonEntry struct {
	key string
	val any
}

type canonObject []canonEntry
type canonNumber string

func checkRawPreamble(raw []byte, opts Options) error {
	if len(raw) == 0 {
		return errors.New("encoding: empty JSON payload")
	}
	if opts.MaxBytes > 0 && len(raw) > opts.MaxBytes {
		return fmt.Errorf("encoding: payload %d exceeds max %d bytes", len(raw), opts.MaxBytes)
	}
	if !utf8.Valid(raw) {
		return errors.New("encoding: invalid UTF-8")
	}
	return rejectLoneSurrogates(raw)
}

func rejectLoneSurrogates(raw []byte) error {
	inStr := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if !inStr {
			if c == '"' {
				inStr = true
			}
			continue
		}
		if c == '"' {
			inStr = false
			continue
		}
		if c != '\\' {
			continue
		}
		if i+1 >= len(raw) {
			return errors.New("encoding: truncated escape sequence")
		}
		if raw[i+1] != 'u' {
			i++
			continue
		}
		if i+6 > len(raw) {
			return errors.New("encoding: truncated unicode escape")
		}
		code, err := strconv.ParseUint(string(raw[i+2:i+6]), 16, 16)
		if err != nil {
			return errors.New("encoding: invalid unicode escape")
		}
		i += 5
		if code >= 0xD800 && code <= 0xDBFF {
			if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
				return errors.New("encoding: unpaired high UTF-16 surrogate")
			}
			low, err := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
			if err != nil || low < 0xDC00 || low > 0xDFFF {
				return errors.New("encoding: unpaired high UTF-16 surrogate")
			}
			i += 6
		} else if code >= 0xDC00 && code <= 0xDFFF {
			return errors.New("encoding: unpaired low UTF-16 surrogate")
		}
	}
	return nil
}

func parseStrictValue(dec *json.Decoder, depth int, opts Options) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("encoding: malformed JSON: %w", err)
	}
	switch v := tok.(type) {
	case nil, bool:
		return v, nil
	case string:
		if !utf8.ValidString(v) {
			return nil, errors.New("encoding: invalid UTF-8 string")
		}
		return v, nil
	case json.Number:
		return canonicalizeNumber(string(v), opts)
	case json.Delim:
		if opts.MaxDepth > 0 && depth+1 > opts.MaxDepth {
			return nil, fmt.Errorf("encoding: JSON nesting depth exceeds max %d", opts.MaxDepth)
		}
		switch v {
		case '{':
			var entries canonObject
			var seen map[string]struct{}
			if opts.RejectDuplicateKeys {
				seen = make(map[string]struct{})
			}
			for dec.More() {
				kt, err := dec.Token()
				if err != nil {
					return nil, fmt.Errorf("encoding: malformed object key: %w", err)
				}
				k, ok := kt.(string)
				if !ok {
					return nil, errors.New("encoding: expected string object key")
				}
				if !utf8.ValidString(k) {
					return nil, errors.New("encoding: invalid UTF-8 object key")
				}
				if seen != nil {
					if _, dup := seen[k]; dup {
						return nil, fmt.Errorf("encoding: duplicate JSON key %q", k)
					}
					seen[k] = struct{}{}
				}
				ev, err := parseStrictValue(dec, depth+1, opts)
				if err != nil {
					return nil, err
				}
				entries = append(entries, canonEntry{key: k, val: ev})
			}
			if _, err := dec.Token(); err != nil {
				return nil, fmt.Errorf("encoding: unterminated object: %w", err)
			}
			sort.SliceStable(entries, func(i, j int) bool {
				return compareUTF16(entries[i].key, entries[j].key) < 0
			})
			return entries, nil
		case '[':
			arr := []any{}
			for dec.More() {
				ev, err := parseStrictValue(dec, depth+1, opts)
				if err != nil {
					return nil, err
				}
				arr = append(arr, ev)
			}
			if _, err := dec.Token(); err != nil {
				return nil, fmt.Errorf("encoding: unterminated array: %w", err)
			}
			return arr, nil
		default:
			return nil, fmt.Errorf("encoding: unexpected delimiter %q", v)
		}
	default:
		return nil, fmt.Errorf("encoding: unexpected token type %T", tok)
	}
}

func canonicalizeNumber(raw string, opts Options) (canonNumber, error) {
	if raw == "" {
		return "", errors.New("encoding: empty number")
	}
	if strings.ContainsAny(raw, ".eE") {
		if opts.RejectFloats {
			return "", fmt.Errorf("encoding: floating-point JSON number %q rejected", raw)
		}
		f, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return "", fmt.Errorf("encoding: invalid float %q", raw)
		}
		if f == 0 {
			return "0", nil
		}
		return canonNumber(formatES6Number(f)), nil
	}
	if raw == "-0" {
		return "0", nil
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return "", fmt.Errorf("encoding: integer %q out of int64 range", raw)
	}
	if opts.RequireSafeInt && (n < MinSafeInt || n > MaxSafeInt) {
		return "", fmt.Errorf("encoding: integer %d outside exact JSON safe range", n)
	}
	return canonNumber(strconv.FormatInt(n, 10)), nil
}

// formatES6Number formats a finite non-zero float64 per RFC 8785 §3.2.2.3
// (ECMA-262 Number::toString) using Go's shortest round-trip exponent form.
func formatES6Number(f float64) string {
	sign := ""
	if f < 0 {
		sign = "-"
		f = -f
	}
	s := strconv.FormatFloat(f, 'e', -1, 64)
	mant, expStr, _ := strings.Cut(s, "e")
	exp, _ := strconv.Atoi(expStr)
	digits := strings.ReplaceAll(mant, ".", "")
	if exp >= -6 && exp <= 20 {
		k := len(digits)
		n := exp + 1
		switch {
		case k <= n:
			return sign + digits + strings.Repeat("0", n-k)
		case n > 0:
			return sign + digits[:n] + "." + digits[n:]
		default:
			return sign + "0." + strings.Repeat("0", -n) + digits
		}
	}
	if len(digits) == 1 {
		return fmt.Sprintf("%s%se%+d", sign, digits, exp)
	}
	return fmt.Sprintf("%s%s.%se%+d", sign, digits[:1], digits[1:], exp)
}

func emitCanonicalValue(buf *bytes.Buffer, v any) error {
	switch tv := v.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if tv {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case string:
		writeJCSString(buf, tv)
	case canonNumber:
		buf.WriteString(string(tv))
	case []any:
		buf.WriteByte('[')
		for i, elem := range tv {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := emitCanonicalValue(buf, elem); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case canonObject:
		buf.WriteByte('{')
		for i, e := range tv {
			if i > 0 {
				buf.WriteByte(',')
			}
			writeJCSString(buf, e.key)
			buf.WriteByte(':')
			if err := emitCanonicalValue(buf, e.val); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		return fmt.Errorf("encoding: unsupported canonical node %T", v)
	}
	return nil
}

// writeJCSString encodes s per RFC 8785 §3.2.2.2 (no HTML escaping of <, >, &).
func writeJCSString(buf *bytes.Buffer, s string) {
	const hexDigits = "0123456789abcdef"
	buf.WriteByte('"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '"':
			buf.WriteString(`\"`)
		case c == '\\':
			buf.WriteString(`\\`)
		case c == '\b':
			buf.WriteString(`\b`)
		case c == '\f':
			buf.WriteString(`\f`)
		case c == '\n':
			buf.WriteString(`\n`)
		case c == '\r':
			buf.WriteString(`\r`)
		case c == '\t':
			buf.WriteString(`\t`)
		case c < 0x20:
			buf.WriteString(`\u00`)
			buf.WriteByte(hexDigits[c>>4])
			buf.WriteByte(hexDigits[c&0x0f])
		default:
			buf.WriteByte(c)
		}
	}
	buf.WriteByte('"')
}

// CompareUTF16 compares two valid UTF-8 strings by their UTF-16 code unit
// sequences (RFC 8785 §3.2.3).
func CompareUTF16(a, b string) int { return compareUTF16(a, b) }

func compareUTF16(a, b string) int {
	if a == b {
		return 0
	}
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			if a[i] < 0x80 && b[i] < 0x80 {
				if a[i] < b[i] {
					return -1
				}
				return 1
			}
			break
		}
	}
	ua := utf16.Encode([]rune(a))
	ub := utf16.Encode([]rune(b))
	m := len(ua)
	if len(ub) < m {
		m = len(ub)
	}
	for i := 0; i < m; i++ {
		if ua[i] != ub[i] {
			if ua[i] < ub[i] {
				return -1
			}
			return 1
		}
	}
	if len(ua) < len(ub) {
		return -1
	}
	if len(ua) > len(ub) {
		return 1
	}
	return 0
}

func reflectToRawJSON(buf *bytes.Buffer, rv reflect.Value, depth int, opts Options) error {
	if !rv.IsValid() {
		buf.WriteString("null")
		return nil
	}
	for rv.Kind() == reflect.Interface || rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			buf.WriteString("null")
			return nil
		}
		rv = rv.Elem()
	}
	if rv.Type() == jsonNumberType {
		cn, err := canonicalizeNumber(rv.String(), opts)
		if err != nil {
			return err
		}
		buf.WriteString(string(cn))
		return nil
	}
	if rv.Type() == rawMessageType {
		raw := rv.Bytes()
		if len(raw) == 0 {
			buf.WriteString("null")
			return nil
		}
		sub := opts
		if sub.MaxDepth > 0 {
			sub.MaxDepth = max(1, sub.MaxDepth-depth)
		}
		canon, err := CanonicalizeJSONWithOptions(raw, sub)
		if err != nil {
			return err
		}
		buf.Write(canon)
		return nil
	}
	if rv.Type() == timeType {
		t := rv.Interface().(time.Time)
		writeJCSString(buf, t.UTC().Format(time.RFC3339Nano))
		return nil
	}
	var jm json.Marshaler
	if rv.CanInterface() && rv.Type().Implements(jsonMarshalerType) {
		jm = rv.Interface().(json.Marshaler)
	} else if rv.CanAddr() && rv.Addr().Type().Implements(jsonMarshalerType) {
		jm = rv.Addr().Interface().(json.Marshaler)
	}
	if jm != nil {
		b, err := jm.MarshalJSON()
		if err != nil {
			return fmt.Errorf("encoding: MarshalJSON failed: %w", err)
		}
		sub := opts
		if sub.MaxDepth > 0 {
			sub.MaxDepth = max(1, sub.MaxDepth-depth)
		}
		canon, err := CanonicalizeJSONWithOptions(b, sub)
		if err != nil {
			return err
		}
		buf.Write(canon)
		return nil
	}

	switch rv.Kind() {
	case reflect.Bool:
		if rv.Bool() {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n := rv.Int()
		if opts.RequireSafeInt && (n < MinSafeInt || n > MaxSafeInt) {
			return fmt.Errorf("encoding: integer %d outside exact JSON safe range", n)
		}
		buf.WriteString(strconv.FormatInt(n, 10))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		u := rv.Uint()
		if opts.RequireSafeInt && u > uint64(MaxSafeInt) {
			return fmt.Errorf("encoding: unsigned integer %d outside exact JSON safe range", u)
		}
		buf.WriteString(strconv.FormatUint(u, 10))
	case reflect.Float32, reflect.Float64:
		f := rv.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return errors.New("encoding: non-finite float is not permitted")
		}
		return fmt.Errorf("encoding: floating-point value %v is not permitted", f)
	case reflect.String:
		s := rv.String()
		if !utf8.ValidString(s) {
			return errors.New("encoding: string contains invalid UTF-8")
		}
		writeJCSString(buf, s)
	case reflect.Slice:
		if rv.IsNil() {
			buf.WriteString("null")
			return nil
		}
		if opts.MaxDepth > 0 && depth+1 > opts.MaxDepth {
			return fmt.Errorf("encoding: nesting depth exceeds max %d", opts.MaxDepth)
		}
		if opts.MaxBytes > 0 && buf.Len() > opts.MaxBytes {
			return fmt.Errorf("encoding: payload exceeds max %d bytes", opts.MaxBytes)
		}
		buf.WriteByte('[')
		for i := 0; i < rv.Len(); i++ {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := reflectToRawJSON(buf, rv.Index(i), depth+1, opts); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case reflect.Array:
		if opts.MaxDepth > 0 && depth+1 > opts.MaxDepth {
			return fmt.Errorf("encoding: nesting depth exceeds max %d", opts.MaxDepth)
		}
		if opts.MaxBytes > 0 && buf.Len() > opts.MaxBytes {
			return fmt.Errorf("encoding: payload exceeds max %d bytes", opts.MaxBytes)
		}
		buf.WriteByte('[')
		for i := 0; i < rv.Len(); i++ {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := reflectToRawJSON(buf, rv.Index(i), depth+1, opts); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case reflect.Map:
		if rv.IsNil() {
			buf.WriteString("null")
			return nil
		}
		if rv.Type().Key().Kind() != reflect.String {
			return errors.New("encoding: map keys must be strings")
		}
		if opts.MaxDepth > 0 && depth+1 > opts.MaxDepth {
			return fmt.Errorf("encoding: nesting depth exceeds max %d", opts.MaxDepth)
		}
		if opts.MaxBytes > 0 && buf.Len() > opts.MaxBytes {
			return fmt.Errorf("encoding: payload exceeds max %d bytes", opts.MaxBytes)
		}
		type kv struct {
			k string
			v reflect.Value
		}
		pairs := make([]kv, 0, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			k := iter.Key().String()
			if !utf8.ValidString(k) {
				return errors.New("encoding: map key contains invalid UTF-8")
			}
			pairs = append(pairs, kv{k: k, v: iter.Value()})
		}
		sort.Slice(pairs, func(i, j int) bool { return compareUTF16(pairs[i].k, pairs[j].k) < 0 })
		buf.WriteByte('{')
		for i, p := range pairs {
			if i > 0 {
				buf.WriteByte(',')
			}
			writeJCSString(buf, p.k)
			buf.WriteByte(':')
			if err := reflectToRawJSON(buf, p.v, depth+1, opts); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	case reflect.Struct:
		if opts.MaxDepth > 0 && depth+1 > opts.MaxDepth {
			return fmt.Errorf("encoding: nesting depth exceeds max %d", opts.MaxDepth)
		}
		if opts.MaxBytes > 0 && buf.Len() > opts.MaxBytes {
			return fmt.Errorf("encoding: payload exceeds max %d bytes", opts.MaxBytes)
		}
		rt := rv.Type()
		type sfv struct {
			name string
			val  reflect.Value
		}
		fields := make([]sfv, 0, rt.NumField())
		for i := 0; i < rt.NumField(); i++ {
			sf := rt.Field(i)
			if !sf.IsExported() {
				continue
			}
			name, omitEmpty, skip := parseJSONTag(sf)
			if skip {
				continue
			}
			fv := rv.Field(i)
			if omitEmpty && isEmptyValue(fv) {
				continue
			}
			fields = append(fields, sfv{name: name, val: fv})
		}
		sort.Slice(fields, func(i, j int) bool { return compareUTF16(fields[i].name, fields[j].name) < 0 })
		buf.WriteByte('{')
		for i, f := range fields {
			if i > 0 {
				buf.WriteByte(',')
			}
			writeJCSString(buf, f.name)
			buf.WriteByte(':')
			if err := reflectToRawJSON(buf, f.val, depth+1, opts); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		return fmt.Errorf("encoding: unsupported type %s", rv.Type())
	}
	return nil
}

func validateTyped(dec *json.Decoder, depth, maxDepth int, t reflect.Type, allowNull bool) error {
	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("encoding: malformed JSON: %w", err)
	}
	for t != nil && t.Kind() == reflect.Pointer {
		allowNull = true
		t = t.Elem()
	}
	if tok == nil {
		if t == nil || allowNull || t == rawMessageType || t.Kind() == reflect.Slice || t.Kind() == reflect.Map || t.Kind() == reflect.Interface {
			return nil
		}
		return fmt.Errorf("encoding: unexpected null for %s", t.Kind())
	}
	if t != nil && (t == rawMessageType || t == timeType || reflect.PointerTo(t).Implements(jsonUnmarshalerType) || reflect.PointerTo(t).Implements(textUnmarshalerType)) {
		return skipTypedToken(dec, tok, depth, maxDepth)
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		if t != nil && (t.Kind() == reflect.Struct || t.Kind() == reflect.Map) {
			return fmt.Errorf("encoding: expected JSON object for %s", t.Kind())
		}
		if t != nil && t.Kind() == reflect.Array {
			return fmt.Errorf("encoding: expected JSON array of length %d", t.Len())
		}
		return nil
	}
	if maxDepth > 0 && depth+1 > maxDepth {
		return fmt.Errorf("encoding: nesting depth exceeds max %d", maxDepth)
	}
	switch delim {
	case '{':
		var fields map[string]reflect.Type
		var mapElem reflect.Type
		isStruct := false
		if t != nil {
			switch t.Kind() {
			case reflect.Struct:
				isStruct = true
				fields = structFieldMap(t)
			case reflect.Map:
				mapElem = t.Elem()
			case reflect.Interface:
			default:
				return fmt.Errorf("encoding: unexpected JSON object for %s", t.Kind())
			}
		}
		seen := make(map[string]struct{})
		for dec.More() {
			kt, err := dec.Token()
			if err != nil {
				return err
			}
			k, ok := kt.(string)
			if !ok {
				return errors.New("encoding: expected string object key")
			}
			if _, dup := seen[k]; dup {
				return fmt.Errorf("encoding: duplicate JSON key %q", k)
			}
			seen[k] = struct{}{}
			var elem reflect.Type
			if isStruct {
				ft, exists := fields[k]
				if !exists {
					return fmt.Errorf("encoding: unknown or wrong-case JSON key %q", k)
				}
				elem = ft
			} else if mapElem != nil {
				elem = mapElem
			}
			if err := validateTyped(dec, depth+1, maxDepth, elem, false); err != nil {
				return err
			}
		}
	case '[':
		var elem reflect.Type
		fixedLen := -1
		if t != nil {
			switch t.Kind() {
			case reflect.Array:
				fixedLen = t.Len()
				elem = t.Elem()
			case reflect.Slice:
				elem = t.Elem()
			case reflect.Interface:
			default:
				return fmt.Errorf("encoding: unexpected JSON array for %s", t.Kind())
			}
		}
		count := 0
		for dec.More() {
			if fixedLen >= 0 && count >= fixedLen {
				return fmt.Errorf("encoding: JSON array length exceeds fixed length %d", fixedLen)
			}
			if err := validateTyped(dec, depth+1, maxDepth, elem, false); err != nil {
				return err
			}
			count++
		}
		if fixedLen >= 0 && count != fixedLen {
			return fmt.Errorf("encoding: expected JSON array of length %d, got %d", fixedLen, count)
		}
	}
	if _, err := dec.Token(); err != nil {
		return err
	}
	return nil
}

func skipTypedToken(dec *json.Decoder, tok json.Token, depth, maxDepth int) error {
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	if maxDepth > 0 && depth+1 > maxDepth {
		return fmt.Errorf("encoding: nesting depth exceeds max %d", maxDepth)
	}
	for dec.More() {
		if delim == '{' {
			if _, err := dec.Token(); err != nil {
				return err
			}
		}
		nt, err := dec.Token()
		if err != nil {
			return err
		}
		if err := skipTypedToken(dec, nt, depth+1, maxDepth); err != nil {
			return err
		}
	}
	_, err := dec.Token()
	return err
}

func structFieldMap(t reflect.Type) map[string]reflect.Type {
	out := make(map[string]reflect.Type, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		sf := t.Field(i)
		if !sf.IsExported() {
			continue
		}
		name, _, skip := parseJSONTag(sf)
		if skip {
			continue
		}
		out[name] = sf.Type
	}
	return out
}

func parseJSONTag(sf reflect.StructField) (name string, omitEmpty, skip bool) {
	tag := sf.Tag.Get("json")
	if tag == "-" {
		return "", false, true
	}
	name, rest, _ := strings.Cut(tag, ",")
	if name == "" {
		name = sf.Name
	}
	for _, opt := range strings.Split(rest, ",") {
		if opt == "omitempty" {
			omitEmpty = true
		}
	}
	return name, omitEmpty, false
}

func isEmptyValue(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Array, reflect.Map, reflect.Slice, reflect.String:
		return v.Len() == 0
	case reflect.Bool:
		return !v.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int() == 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return v.Uint() == 0
	case reflect.Interface, reflect.Pointer:
		return v.IsNil()
	default:
		return v.IsZero()
	}
}
