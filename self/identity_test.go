package self_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self"
)

func testDigest(seed string) self.Digest {
	return self.DigestBytes([]byte(seed))
}

func testRef(id, rev string) self.Ref {
	return self.Ref{ID: id, Revision: rev, Digest: testDigest(id + "@" + rev)}
}

func TestAudiencePartitionKeyMatchesMaterMemory(t *testing.T) {
	// Golden vectors computed directly via github.com/WillBeebe/mater/memory.Audience.Key
	// at pinned mater commit b2fd4b5bf56ce565a4882489d423b7503e3ec91d.
	cases := []struct {
		name string
		aud  self.Audience
		want string
	}{
		{
			name: "restart_fixture_task_scoped",
			aud: self.Audience{
				Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
				Conversation: "alpha", Purpose: "review", Task: "task-1",
			},
			want: "76ad91fde7becda18174885003bf0834b930692ee7f29282453bcd687dfcd522",
		},
		{
			name: "taskless_distinct_from_task_scoped",
			aud: self.Audience{
				Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
				Conversation: "alpha", Purpose: "review", Task: "",
			},
			want: "0c2cc4a1f82f04a551a0c8e11c55b7b017ac7a33cf0a8e41deb2e5e80407150d",
		},
		{
			name: "html_chars_match_json_marshal_escaping",
			aud: self.Audience{
				Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
				Conversation: "a<b&c>d", Purpose: "review", Task: "task-1",
			},
			want: "20dd361c643d21c43cced3183890873a07b8b74ea251eaadbf0edd0ab198009e",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.aud.PartitionKey(); got != tc.want {
				t.Fatalf("PartitionKey() = %s, want %s", got, tc.want)
			}
			if got := tc.aud.Key(); got != tc.want {
				t.Fatalf("Key() = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestAudienceValidationAndIsolation(t *testing.T) {
	base := self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "review", Task: "task-1",
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("base.Validate() unexpected error: %v", err)
	}
	if !base.IsTaskScoped() {
		t.Fatal("expected IsTaskScoped() == true")
	}
	if !base.MatchesSubject(self.Subject{Tenant: "demo", ID: "ada-01"}) {
		t.Fatal("expected MatchesSubject true")
	}
	if base.MatchesSubject(self.Subject{Tenant: "demo", ID: "ada-02"}) {
		t.Fatal("expected MatchesSubject false for different subject")
	}
	if got := base.SubjectID(); !got.Equal(self.Subject{Tenant: "demo", ID: "ada-01"}) {
		t.Fatalf("SubjectID() = %+v", got)
	}

	// Varying each of the six fields individually yields a distinct partition key.
	baseKey := base.PartitionKey()
	variants := []self.Audience{
		{Tenant: "other", Subject: base.Subject, Principal: base.Principal, Conversation: base.Conversation, Purpose: base.Purpose, Task: base.Task},
		{Tenant: base.Tenant, Subject: "ada-02", Principal: base.Principal, Conversation: base.Conversation, Purpose: base.Purpose, Task: base.Task},
		{Tenant: base.Tenant, Subject: base.Subject, Principal: "operator-02", Conversation: base.Conversation, Purpose: base.Purpose, Task: base.Task},
		{Tenant: base.Tenant, Subject: base.Subject, Principal: base.Principal, Conversation: "beta", Purpose: base.Purpose, Task: base.Task},
		{Tenant: base.Tenant, Subject: base.Subject, Principal: base.Principal, Conversation: base.Conversation, Purpose: "audit", Task: base.Task},
		{Tenant: base.Tenant, Subject: base.Subject, Principal: base.Principal, Conversation: base.Conversation, Purpose: base.Purpose, Task: "task-2"},
		{Tenant: base.Tenant, Subject: base.Subject, Principal: base.Principal, Conversation: base.Conversation, Purpose: base.Purpose, Task: ""},
	}
	for i, v := range variants {
		if v.PartitionKey() == baseKey {
			t.Fatalf("variant %d collided with base partition key", i)
		}
		if v.Equal(base) {
			t.Fatalf("variant %d unexpectedly equal to base", i)
		}
	}

	// Empty task is allowed on Validate() and taskless profiles, never matches task-1,
	// and is rejected on ValidateTaskScoped() and ReadingProfileTask.
	taskless := base
	taskless.Task = ""
	if err := taskless.Validate(); err != nil {
		t.Fatalf("taskless.Validate() unexpected error: %v", err)
	}
	if taskless.IsTaskScoped() {
		t.Fatal("expected IsTaskScoped() == false")
	}
	if err := taskless.ValidateTaskScoped(); err == nil {
		t.Fatal("expected ValidateTaskScoped to reject empty task")
	}
	for _, p := range self.AllReadingProfiles() {
		err := taskless.ValidateForProfile(p)
		if p == self.ReadingProfileTask && err == nil {
			t.Fatal("expected ReadingProfileTask to reject empty task")
		}
		if p != self.ReadingProfileTask && err != nil {
			t.Fatalf("profile %q unexpectedly rejected taskless audience: %v", p, err)
		}
	}
	if err := base.ValidateForProfile("bogus"); err == nil {
		t.Fatal("expected ValidateForProfile to reject unknown profile")
	}

	// Missing mandatory fields, whitespace padding, control chars, invalid UTF-8, oversize.
	bad := []self.Audience{
		{Subject: "a", Principal: "p", Conversation: "c", Purpose: "r"},
		{Tenant: "t", Principal: "p", Conversation: "c", Purpose: "r"},
		{Tenant: "t", Subject: "a", Conversation: "c", Purpose: "r"},
		{Tenant: "t", Subject: "a", Principal: "p", Purpose: "r"},
		{Tenant: "t", Subject: "a", Principal: "p", Conversation: "c"},
		{Tenant: " t ", Subject: "a", Principal: "p", Conversation: "c", Purpose: "r"},
		{Tenant: "t", Subject: "a\x00", Principal: "p", Conversation: "c", Purpose: "r"},
		{Tenant: "t", Subject: "a\n", Principal: "p", Conversation: "c", Purpose: "r"},
		{Tenant: "t", Subject: string([]byte{0xff, 0xfe}), Principal: "p", Conversation: "c", Purpose: "r"},
		{Tenant: "t", Subject: strings.Repeat("x", self.MaxIDLen+1), Principal: "p", Conversation: "c", Purpose: "r"},
		{Tenant: "t", Subject: "a", Principal: "p", Conversation: "c", Purpose: "r", Task: " "},
	}
	for i, b := range bad {
		if err := b.Validate(); err == nil {
			t.Fatalf("bad[%d] %+v unexpectedly passed Validate()", i, b)
		}
	}
}

func TestSubjectLineageAndFork(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.FixedZone("EST", -5*3600))
	subj := self.Subject{Tenant: "demo", ID: "ada-01"}
	if err := subj.Validate(); err != nil {
		t.Fatalf("subj.Validate(): %v", err)
	}
	if !subj.MatchesIdentity("demo", "ada-01") || subj.MatchesIdentity("other", "ada-01") {
		t.Fatal("MatchesIdentity mismatch")
	}
	if subj.Key() == (self.Subject{Tenant: "demo", ID: "ada-02"}).Key() {
		t.Fatal("subject keys collided")
	}

	origin := testRef("prov-1", "r1")
	lin, err := self.NewLineage(subj, now, &origin)
	if err != nil {
		t.Fatalf("NewLineage: %v", err)
	}
	if lin.CreatedAt.Location() != time.UTC {
		t.Fatal("NewLineage did not normalize CreatedAt to UTC")
	}
	origin.ID = "mutated"
	if lin.OriginRef.ID != "prov-1" {
		t.Fatal("NewLineage did not clone originRef")
	}

	// Invalid lineages.
	badLin := lin
	badLin.Schema = 2
	if err := badLin.Validate(); err == nil {
		t.Fatal("expected schema 2 rejection")
	}
	badLin = lin
	badLin.CreatedAt = time.Time{}
	if err := badLin.Validate(); err == nil {
		t.Fatal("expected zero CreatedAt rejection")
	}
	selfOrigin := subj
	badLin = lin
	badLin.OriginSubject = &selfOrigin
	if err := badLin.Validate(); err == nil {
		t.Fatal("expected self originSubject rejection")
	}
	crossTenant := self.Subject{Tenant: "other", ID: "ada-00"}
	badLin = lin
	badLin.OriginSubject = &crossTenant
	if err := badLin.Validate(); err == nil {
		t.Fatal("expected cross-tenant originSubject rejection")
	}

	// Permanent fork (C01, C02).
	forkRef := testRef("fork-doc", "r1")
	fr, err := lin.Fork("ada-02", now.Add(time.Hour), &forkRef)
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	if fr.Subject.Equal(subj) || fr.Subject.Tenant != "demo" || fr.Subject.ID != "ada-02" {
		t.Fatalf("unexpected forked subject: %+v", fr.Subject)
	}
	if fr.Lineage.OriginSubject == nil || !fr.Lineage.OriginSubject.Equal(subj) {
		t.Fatalf("unexpected originSubject: %+v", fr.Lineage.OriginSubject)
	}
	if fr.InheritedGrants == nil || len(fr.InheritedGrants) != 0 {
		t.Fatalf("expected empty non-nil InheritedGrants, got %#v", fr.InheritedGrants)
	}
	if fr.InheritedDuties == nil || len(fr.InheritedDuties) != 0 {
		t.Fatalf("expected empty non-nil InheritedDuties, got %#v", fr.InheritedDuties)
	}
	if fr.InheritedHistory == nil || len(fr.InheritedHistory) != 0 {
		t.Fatalf("expected empty non-nil InheritedHistory, got %#v", fr.InheritedHistory)
	}
	if err := fr.Validate(); err != nil {
		t.Fatalf("fr.Validate(): %v", err)
	}
	badGrant := fr.Clone()
	badGrant.InheritedGrants = []string{"admin"}
	if err := badGrant.Validate(); err == nil {
		t.Fatal("expected ForkResult with inherited grant to fail Validate()")
	}
	badDuty := fr.Clone()
	badDuty.InheritedDuties = []self.DutyRef{{ID: "d1", Owner: "host", Status: "open", ScopeRef: "s"}}
	if err := badDuty.Validate(); err == nil {
		t.Fatal("expected ForkResult with inherited duty to fail Validate()")
	}

	// Reusing the same subject ID on fork must fail.
	if _, err := subj.Fork("ada-01", now, nil); err == nil {
		t.Fatal("expected fork with identical subject ID to fail")
	}
	if _, err := subj.Fork("", now, nil); err == nil {
		t.Fatal("expected fork with empty subject ID to fail")
	}
	if _, err := subj.Fork("ada-03", time.Time{}, nil); err == nil {
		t.Fatal("expected fork with zero time to fail")
	}
}

func TestIncarnationAndRoles(t *testing.T) {
	roles := self.AllIncarnationRoles()
	for _, r := range roles {
		if err := r.Validate(); err != nil {
			t.Fatalf("role %q invalid: %v", r, err)
		}
		if r.CanAttemptPublication() != (r == self.IncarnationRolePrimary) {
			t.Fatalf("role %q CanAttemptPublication=%v", r, r.CanAttemptPublication())
		}
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("marshal %q: %v", r, err)
		}
		var out self.IncarnationRole
		if err := json.Unmarshal(raw, &out); err != nil || out != r {
			t.Fatalf("round-trip %q: out=%q err=%v", r, out, err)
		}
	}
	var badRole self.IncarnationRole
	for _, raw := range []string{`"admin"`, `""`, `123`, `null`} {
		if err := json.Unmarshal([]byte(raw), &badRole); err == nil {
			t.Fatalf("expected rejection for role %s", raw)
		}
	}

	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	subj := self.Subject{Tenant: "demo", ID: "ada-01"}
	cfgA := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: testDigest("cfg-a")}
	if !cfgA.IsPinned() {
		t.Fatal("expected cfgA pinned")
	}
	if (self.ConfigRef{ID: "cfg-a"}).IsPinned() {
		t.Fatal("expected unpinned cfg-a")
	}

	cog := self.CognitiveConfig{
		Schema: self.SchemaVersion, Ref: cfgA,
		ModelProfile: "model-a", Provider: "synth-a",
		PolicyProfile: "policy-1", ToolProfile: "tools-1", Environment: "local",
	}
	if err := cog.Validate(); err != nil {
		t.Fatalf("cog.Validate(): %v", err)
	}
	cfgB := self.ConfigRef{ID: "cfg-b", Revision: "r2", Digest: testDigest("cfg-b")}
	cogB, err := cog.WithModelProfile("model-b", "synth-b", cfgB)
	if err != nil {
		t.Fatalf("WithModelProfile: %v", err)
	}
	if cogB.PolicyProfile != cog.PolicyProfile || cogB.ToolProfile != cog.ToolProfile || cogB.ModelProfile != "model-b" {
		t.Fatalf("unexpected cogB: %+v", cogB)
	}

	inc := self.Incarnation{
		Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-41",
		Role: self.IncarnationRolePrimary, ConfigRef: cfgA, StartedAt: t0,
	}
	if err := inc.Validate(); err != nil {
		t.Fatalf("inc.Validate(): %v", err)
	}

	// Self-predecessor rejected.
	bad := inc
	bad.Predecessor = "i-41"
	if err := bad.Validate(); err == nil {
		t.Fatal("expected self-predecessor rejection")
	}

	// Process-only restart keeps subject & configRef.
	restarted, err := inc.Restart("i-42", t0.Add(time.Minute))
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if !restarted.SameSubject(inc) || restarted.Predecessor != "i-41" || !restarted.ConfigRef.Equal(cfgA) || restarted.InstanceID != "i-42" {
		t.Fatalf("unexpected restarted incarnation: %+v", restarted)
	}
	if _, err := inc.Restart("i-41", t0.Add(time.Minute)); err == nil {
		t.Fatal("expected restart with same instanceID to fail")
	}

	// Model-only swap keeps subject & instanceID.
	swapped, err := inc.WithConfig(cfgB)
	if err != nil {
		t.Fatalf("WithConfig: %v", err)
	}
	if !swapped.SameSubject(inc) || swapped.InstanceID != "i-41" || !swapped.ConfigRef.Equal(cfgB) {
		t.Fatalf("unexpected swapped incarnation: %+v", swapped)
	}

	// Delegation keeps subject, sets role=delegated, cannot publish.
	del, err := inc.Delegate("i-41-d1", cfgA, t0.Add(2*time.Minute))
	if err != nil {
		t.Fatalf("Delegate: %v", err)
	}
	if !del.SameSubject(inc) || del.Role != self.IncarnationRoleDelegated || del.Role.CanAttemptPublication() || del.Predecessor != "i-41" {
		t.Fatalf("unexpected delegated incarnation: %+v", del)
	}
	if _, err := inc.Delegate("i-41", cfgA, t0.Add(2*time.Minute)); err == nil {
		t.Fatal("expected delegate with same instanceID to fail")
	}
}

func ExampleIncarnation_Restart() {
	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	inc := self.Incarnation{
		Schema:     self.SchemaVersion,
		Subject:    self.Subject{Tenant: "demo", ID: "ada-01"},
		InstanceID: "i-41",
		Role:       self.IncarnationRolePrimary,
		ConfigRef:  self.ConfigRef{ID: "cfg-a"},
		StartedAt:  t0,
	}
	next, _ := inc.Restart("i-42", t0.Add(time.Minute))
	fmt.Println(next.Subject, next.InstanceID, next.Predecessor, next.ConfigRef.ID)
	// Output: demo/ada-01 i-42 i-41 cfg-a
}

func ExampleIncarnation_WithConfig() {
	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	inc := self.Incarnation{
		Schema:     self.SchemaVersion,
		Subject:    self.Subject{Tenant: "demo", ID: "ada-01"},
		InstanceID: "i-41",
		Role:       self.IncarnationRolePrimary,
		ConfigRef:  self.ConfigRef{ID: "cfg-a"},
		StartedAt:  t0,
	}
	next, _ := inc.WithConfig(self.ConfigRef{ID: "cfg-b"})
	fmt.Println(next.Subject, next.InstanceID, next.ConfigRef.ID)
	// Output: demo/ada-01 i-41 cfg-b
}

func ExampleIncarnation_Delegate() {
	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	primary := self.Incarnation{
		Schema:     self.SchemaVersion,
		Subject:    self.Subject{Tenant: "demo", ID: "ada-01"},
		InstanceID: "i-41",
		Role:       self.IncarnationRolePrimary,
		ConfigRef:  self.ConfigRef{ID: "cfg-a"},
		StartedAt:  t0,
	}
	del, _ := primary.Delegate("i-41-d1", primary.ConfigRef, t0.Add(time.Second))
	fmt.Println(del.Subject, del.InstanceID, del.Role, del.Role.CanAttemptPublication())
	// Output: demo/ada-01 i-41-d1 delegated false
}

func ExampleFork() {
	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	parent := self.Subject{Tenant: "demo", ID: "ada-01"}
	origin := self.Ref{ID: "charter", Revision: "v1", Digest: self.DigestBytes([]byte("charter-v1"))}
	res, _ := self.Fork(parent, "ada-02", t0, &origin)
	fmt.Println(res.Subject, res.Lineage.OriginSubject, len(res.InheritedGrants), len(res.InheritedDuties), len(res.InheritedHistory))
	// Output: demo/ada-02 demo/ada-01 0 0 0
}
