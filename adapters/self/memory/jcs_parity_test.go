package memory_test

import (
	"bytes"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self"
	evcontract "github.com/WillBeebe/eventum/contract"
)

func TestCanonicalJSONParityWithEventumContract(t *testing.T) {
	ts := time.Date(2026, 1, 2, 7, 0, 0, 500000000, time.FixedZone("EST", -5*3600))
	type nested struct {
		Z     string         `json:"z"`
		A     int64          `json:"a"`
		Empty []string       `json:"empty"`
		Nil   []string       `json:"nil"`
		Omit  string         `json:"omit,omitempty"`
		Skip  string         `json:"-"`
		At    time.Time      `json:"at"`
		Count self.Uint64Str `json:"count"`
		Cost  self.Decimal   `json:"cost"`
	}
	vectors := []any{
		nil,
		true,
		false,
		int64(0),
		int64(9007199254740991),
		int64(-9007199254740991),
		"a/b<c>&d",
		"\x00\x01\b\f\n\r\t\x1f",
		map[string]any{
			"\uFB33":     "hebrew",
			"\uE000":     "pua",
			"\U0001F600": "grin",
			"a":          "ascii",
			"\r":         "cr",
			"1":          "one",
		},
		nested{
			Z: "x<y&z>/w", A: -42, Empty: []string{}, Skip: "hidden",
			At: ts, Count: self.Uint64Str(18446744073709551615),
			Cost: self.Decimal{Value: -125, Scale: 2, Unit: "usd"},
		},
		self.Audience{
			Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
			Conversation: "alpha", Purpose: "review", Task: "task-1",
		},
		"",
		[]any{},
		map[string]any{},
		"line\u2028sep\u2029par",
		[]map[string]any{{"b": int64(2), "a": int64(1)}, {"\U0001D11E": "clef", "\uE000": "pua"}},
		self.DefaultFeatureFlags(),
		self.HeadValue{
			Schema:               self.SchemaVersion,
			Subject:              self.Subject{Tenant: "demo", ID: "ada-01"},
			Partition:            "part-1",
			Sequence:             self.Uint64Str(2),
			ParentID:             "gen-1",
			GenerationID:         "gen-2",
			LogicalDigest:        self.DigestBytes([]byte("gen-2")),
			OwnerEpoch:           self.Uint64Str(1),
			PublicationOperation: "pub-2",
		},
		self.Cut{
			Subject:                self.Subject{Tenant: "demo", ID: "ada-01"},
			Partition:              "part-1",
			ApprovedManifestDigest: self.DigestBytes([]byte("manifest-1")),
			MemoryPin:              "pin-1",
			PolicyRevision:         "policy-1",
			DisclosureRevision:     "disc-1",
			ConfigRef:              self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
			AsOf:                   ts,
			SourcePins: []self.SourcePin{{
				SourceID: "builds", Placement: "seat-a", Lineage: "lin-1",
				Role: "primary", Schema: "v1", Boundary: "b18", Revision: "r1",
				Digest: self.DigestBytes([]byte("builds")), Required: true,
				Coverage: self.CoverageComplete,
			}},
			RevocationWatermark: "wm-1",
		},
		self.FacetPayload{
			Schema:            self.SchemaVersion,
			Kind:              self.FacetKnowledge,
			Subject:           self.Subject{Tenant: "demo", ID: "ada-01"},
			Partition:         "part-1",
			LogicalDigest:     self.DigestBytes([]byte("facet-k")),
			CanonicalJSON:     json.RawMessage(`{"a":1,"b":"x<y>&z"}`),
			InputDependencies: []string{"builds", "statements"},
		},
		self.Claim{
			Schema:     self.SchemaVersion,
			ID:         "claim-1",
			Revision:   "r1",
			Subject:    self.Subject{Tenant: "demo", ID: "ada-01"},
			Predicate:  "history.observed",
			TypedValue: json.RawMessage(`{"build":18,"tag":"a<b&c"}`),
			ScopeRef:   "part-1",
			Origin:     self.OriginObserved,
			Finding:    self.FindingSupported,
			Currency:   self.CurrencyCurrent,
			ValidFrom:  ts,
			Supporting: []self.Ref{},
			Contrary:   []self.Ref{},
			DependsOn:  []self.Ref{},
			Coverage:   self.CoverageComplete,
		},
		self.ReadingBinding{
			Audience:            self.Audience{Tenant: "demo", Subject: "ada-01", Principal: "operator-01", Conversation: "alpha", Purpose: "review", Task: "task-1"},
			Profile:             self.ReadingProfileWake,
			GenerationID:        "gen-2",
			MemoryPin:           "pin-1",
			PolicyRevision:      "policy-1",
			DisclosureRevision:  "disc-1",
			RevocationWatermark: "wm-1",
			LedgerCheckpoint:    "L9",
			CurrentConfigRef:    self.ConfigRef{ID: "cfg-b", Revision: "r2", Digest: self.DigestBytes([]byte("cfg-b"))},
			HostStateRevision:   "hs-2",
			ValidUntil:          ts.Add(time.Hour),
			Limits:              self.DefaultLimits(),
		},
	}
	for i, v := range vectors {
		got, err := self.CanonicalJSON(v)
		if err != nil {
			t.Fatalf("vector[%d] self.CanonicalJSON(%T): %v", i, v, err)
		}
		want, err := evcontract.CanonicalizeValue(v)
		if err != nil {
			t.Fatalf("vector[%d] eventum.CanonicalizeValue(%T): %v", i, v, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("vector[%d] mismatch:\nself:    %s\neventum: %s", i, got, want)
		}
		var indented bytes.Buffer
		if ierr := json.Indent(&indented, want, "", "  "); ierr == nil {
			gotRaw, rerr := self.CanonicalizeRawJSON(indented.Bytes())
			if rerr != nil {
				t.Fatalf("vector[%d] self.CanonicalizeRawJSON(%T): %v", i, v, rerr)
			}
			if !bytes.Equal(gotRaw, want) {
				t.Fatalf("vector[%d] raw JSON mismatch:\nself-raw: %s\neventum:  %s", i, gotRaw, want)
			}
		}
	}

	// Raw JSON with HTML escapes and unsorted keys matches eventum/contract canonicalization.
	rawIn := []byte(`{"\uE000":"pua","b":"x\u003cy\u0026z","a":1,"\uD834\uDD1E":"clef"}`)
	gotRaw, err := self.CanonicalizeRawJSON(rawIn)
	if err != nil {
		t.Fatalf("self.CanonicalizeRawJSON(rawIn): %v", err)
	}
	wantRaw, err := evcontract.CanonicalizeValue(json.RawMessage(rawIn))
	if err != nil {
		t.Fatalf("eventum.CanonicalizeValue(rawIn): %v", err)
	}
	if !bytes.Equal(gotRaw, wantRaw) {
		t.Fatalf("rawIn mismatch:\nself:    %s\neventum: %s", gotRaw, wantRaw)
	}

	// Both reject floats, NaN, Inf, out-of-range integers, and invalid UTF-8.
	for _, bad := range []any{1.5, float32(0.5), math.NaN(), math.Inf(1), math.Inf(-1), int64(1 << 53), -int64(1 << 53), string([]byte{0xff})} {
		_, e1 := self.CanonicalJSON(bad)
		_, e2 := evcontract.CanonicalizeValue(bad)
		if e1 == nil || e2 == nil {
			t.Fatalf("expected both canonicalizers to reject %T(%v): self=%v eventum=%v", bad, bad, e1, e2)
		}
	}
}
