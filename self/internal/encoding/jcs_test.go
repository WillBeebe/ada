package encoding_test

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self/internal/encoding"
)

func TestCanonicalizeJSONGoldenAndRFC8785(t *testing.T) {
	// RFC 8785 §3.2.2.2 escaping & literals, -0 normalization, safe 53-bit ints.
	in := `{"z":"a/b<c>&d","ctrl":"\u0000\u0001\b\f\n\r\t\u001f","negzero":-0,"safe_max":9007199254740991,"safe_min":-9007199254740991,"arr":[3,1,2],"empty":[]}`
	want := `{"arr":[3,1,2],"ctrl":"\u0000\u0001\b\f\n\r\t\u001f","empty":[],"negzero":0,"safe_max":9007199254740991,"safe_min":-9007199254740991,"z":"a/b<c>&d"}`
	got, err := encoding.CanonicalizeJSON([]byte(in))
	if err != nil {
		t.Fatalf("CanonicalizeJSON: %v", err)
	}
	if string(got) != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}

	// RFC 8785 §3.2.3 UTF-16 code unit ordering:
	// U+1F600 (\uD83D\uDE00) must sort BEFORE U+E000 and U+FB33 (opposite of UTF-8 byte order).
	utf16In := `{"\uFB33":"hebrew","\uE000":"pua","\uD83D\uDE00":"grin","a":"ascii","\r":"cr","1":"one"}`
	utf16Want := "{\"\\r\":\"cr\",\"1\":\"one\",\"a\":\"ascii\",\"\U0001F600\":\"grin\",\"\uE000\":\"pua\",\"\uFB33\":\"hebrew\"}"
	utf16Got, err := encoding.CanonicalizeJSON([]byte(utf16In))
	if err != nil {
		t.Fatalf("UTF-16 CanonicalizeJSON: %v", err)
	}
	if string(utf16Got) != utf16Want {
		t.Fatalf("UTF-16 order mismatch:\ngot  %x (%s)\nwant %x (%s)", utf16Got, utf16Got, utf16Want, utf16Want)
	}

	// Shuffled map keys and nested structs produce identical canonical bytes.
	m1 := map[string]any{"b": 2, "a": []any{"x", true, nil}, "c": map[string]any{"z": 1, "y": 0}}
	m2 := map[string]any{"c": map[string]any{"y": 0, "z": 1}, "b": 2, "a": []any{"x", true, nil}}
	b1, err := encoding.CanonicalizeValue(m1)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := encoding.CanonicalizeValue(m2)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b1, b2) {
		t.Fatalf("shuffled maps differed: %s vs %s", b1, b2)
	}
	wantMap := `{"a":["x",true,null],"b":2,"c":{"y":0,"z":1}}`
	if string(b1) != wantMap {
		t.Fatalf("map canonical = %s, want %s", b1, wantMap)
	}

	// Time normalization to UTC RFC3339Nano and empty vs nil slices.
	ts := time.Date(2026, 1, 2, 7, 0, 0, 123000000, time.FixedZone("EST", -5*3600))
	type sample struct {
		At    time.Time `json:"at"`
		Empty []string  `json:"empty"`
		Nil   []string  `json:"nil"`
		Omit  string    `json:"omit,omitempty"`
		Skip  string    `json:"-"`
	}
	sb, err := encoding.CanonicalizeValue(sample{At: ts, Empty: []string{}, Skip: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	wantSample := `{"at":"2026-01-02T12:00:00.123Z","empty":[],"nil":null}`
	if string(sb) != wantSample {
		t.Fatalf("sample = %s, want %s", sb, wantSample)
	}
}

func TestDomainDigestSeparationAndGolden(t *testing.T) {
	d1, err := encoding.DomainDigest("sui.test/v1", 1, map[string]any{"k": "v"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(d1, "sha256:") || len(d1) != 71 {
		t.Fatalf("unexpected digest format: %q", d1)
	}
	// Golden SHA-256 of `["sui.test/v1",1,{"k":"v"}]`.
	const wantGolden = "sha256:d27ae65ffa42310b1b431a232f60820385775dd06cc0c44a00a403d2a2275602"
	if d1 != wantGolden {
		t.Fatalf("golden digest mismatch: got %s want %s", d1, wantGolden)
	}
	d2, err := encoding.DomainDigest("sui.other/v1", 1, map[string]any{"k": "v"})
	if err != nil {
		t.Fatal(err)
	}
	d3, err := encoding.DomainDigest("sui.test/v1", 2, map[string]any{"k": "v"})
	if err != nil {
		t.Fatal(err)
	}
	if d1 == d2 || d1 == d3 || d2 == d3 {
		t.Fatalf("domain/version separation failed: d1=%s d2=%s d3=%s", d1, d2, d3)
	}
	// Cross-check exact SHA-256 of canonical array bytes.
	canon, _ := encoding.CanonicalizeValue([]any{"sui.test/v1", uint32(1), map[string]any{"k": "v"}})
	if string(canon) != `["sui.test/v1",1,{"k":"v"}]` {
		t.Fatalf("unexpected domain frame: %s", canon)
	}
	if _, err := encoding.DomainDigest("", 1, "x"); err == nil {
		t.Fatal("expected empty domain rejection")
	}
}

func TestCanonicalizeAndDecodeRejectInvalid(t *testing.T) {
	badJSON := []struct {
		name string
		raw  []byte
		want string
	}{
		{"empty", []byte{}, "empty"},
		{"invalid_utf8", []byte{'"', 0xff, '"'}, "UTF-8"},
		{"lone_high_surrogate", []byte(`"\uD800"`), "surrogate"},
		{"lone_high_followed_by_ascii", []byte(`"\uD800\u0041"`), "surrogate"},
		{"lone_low_surrogate", []byte(`"\uDC00"`), "surrogate"},
		{"duplicate_key", []byte(`{"a":1,"a":2}`), "duplicate"},
		{"escaped_duplicate_key", []byte(`{"\u0061":1,"a":2}`), "duplicate"},
		{"float_decimal", []byte(`{"a":1.5}`), "floating-point"},
		{"float_dot_zero", []byte(`{"a":1.0}`), "floating-point"},
		{"float_exponent", []byte(`{"a":1e2}`), "floating-point"},
		{"int_above_safe", []byte(`{"a":9007199254740992}`), "safe range"},
		{"int_below_safe", []byte(`{"a":-9007199254740992}`), "safe range"},
		{"trailing_data", []byte(`{"a":1} {}`), "trailing"},
		{"nesting_too_deep", []byte(strings.Repeat("[", encoding.DefaultMaxDepth+1) + strings.Repeat("]", encoding.DefaultMaxDepth+1)), "depth"},
		{"raw_nan", []byte(`NaN`), "malformed"},
	}
	for _, tc := range badJSON {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := encoding.CanonicalizeJSON(tc.raw); err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.want)
			} else if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err=%q, want substring %q", err.Error(), tc.want)
			}
		})
	}

	opts := encoding.DefaultOptions()
	opts.MaxBytes = 8
	if _, err := encoding.CanonicalizeJSONWithOptions([]byte(`{"long":"value"}`), opts); err == nil {
		t.Fatal("expected MaxBytes rejection")
	}

	for _, badVal := range []any{1.5, float32(2.0), math.NaN(), math.Inf(1), math.Inf(-1), int64(encoding.MaxSafeInt + 1), uint64(encoding.MaxSafeInt + 1), string([]byte{0xff}), json.Number("1.2")} {
		if _, err := encoding.CanonicalizeValue(badVal); err == nil {
			t.Fatalf("CanonicalizeValue accepted %T(%v)", badVal, badVal)
		}
	}

	type inner struct {
		X int `json:"x"`
	}
	type target struct {
		Name  string `json:"name"`
		Pair  [2]int `json:"pair"`
		Count int    `json:"count"`
		Sub   inner  `json:"sub,omitempty"`
		Skip  string `json:"-"`
	}
	var dst target
	if err := encoding.DecodeStrict([]byte(`{"name":"ok","pair":[1,2],"count":3}`), &dst); err != nil {
		t.Fatalf("DecodeStrict valid: %v", err)
	}
	for _, bad := range []string{
		`{"name":"ok","Name":"shadow","pair":[1,2],"count":3}`,
		`{"Name":"ok","pair":[1,2],"count":3}`,
		`{"name":"ok","pair":[1],"count":3}`,
		`{"name":"ok","pair":[1,2,3],"count":3}`,
		`{"name":"ok","pair":[1,2],"count":3.0}`,
		`{"name":"ok","pair":[1,2],"count":3,"extra":1}`,
		`{"name":"ok","pair":[1,2],"count":3,"Skip":"x"}`,
		`{"name":null,"pair":[1,2],"count":3}`,
		`{"name":"ok","pair":null,"count":3}`,
		`{"name":"ok","pair":[1,2],"count":3,"sub":null}`,
	} {
		var out target
		if err := encoding.DecodeStrict([]byte(bad), &out); err == nil {
			t.Fatalf("DecodeStrict accepted %s", bad)
		}
	}
	var nilPtr *target
	if err := encoding.DecodeStrict([]byte(`{}`), nilPtr); err == nil {
		t.Fatal("DecodeStrict accepted nil pointer")
	}
	if err := encoding.DecodeStrict([]byte(`{}`), dst); err == nil {
		t.Fatal("DecodeStrict accepted non-pointer")
	}

	// RFC 8785 §3.2.2.3 / ECMA-262 formatting when RejectFloats=false.
	floatOpts := encoding.DefaultOptions()
	floatOpts.RejectFloats = false
	for _, tc := range [][2]string{
		{`-0.0`, `0`},
		{`1.0`, `1`},
		{`1e20`, `100000000000000000000`},
		{`1e21`, `1e+21`},
		{`1e-6`, `0.000001`},
		{`1e-7`, `1e-7`},
		{`333333333.33333329`, `333333333.3333333`},
	} {
		got, err := encoding.CanonicalizeJSONWithOptions([]byte(tc[0]), floatOpts)
		if err != nil || string(got) != tc[1] {
			t.Fatalf("ES6 float %s -> (%q, %v), want %q", tc[0], got, err, tc[1])
		}
	}
}
