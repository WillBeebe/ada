package eventum_test

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/ada"
	adaeventum "github.com/WillBeebe/ada/adapters/eventum"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/obligation"
)

func TestA02IssuerAndCommitmentHostWiring(t *testing.T) {
	st, err := reviewwatch.OpenSQLite(t.Context(), filepath.Join(t.TempDir(), "ev.db"), reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	rxDef, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st})
	if err != nil {
		t.Fatal(err)
	}
	if rxDef.Issuer() != "ada-eventum" {
		t.Fatalf("default Issuer = %q, want ada-eventum", rxDef.Issuer())
	}

	rxCustom, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st, Issuer: "ada-eventum-east"})
	if err != nil {
		t.Fatal(err)
	}
	if rxCustom.Issuer() != "ada-eventum-east" {
		t.Fatalf("custom Issuer = %q, want ada-eventum-east", rxCustom.Issuer())
	}

	for _, bad := range []string{" ", " ada-eventum", "ada-eventum ", "ada/eventum"} {
		if _, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st, Issuer: bad}); err == nil {
			t.Fatalf("NewReceiver accepted invalid issuer %q", bad)
		}
	}

	scope := mater.Scope{Tenant: "t1", Application: "a02-issuer", Subject: "s1", Kind: mater.Obligation}
	obStore, err := ada.OpenDurableStore(filepath.Join(t.TempDir(), "ob"), scope, 100)
	if err != nil {
		t.Fatal(err)
	}
	manifest := ada.DefaultCommitmentManifest(scope, "v1", nil)
	if _, err := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: obStore, Manifest: manifest, Receiver: rxDef, ExpectedIssuer: "ada-eventum",
	}); err != nil {
		t.Fatalf("matching ExpectedIssuer failed: %v", err)
	}
	if _, err := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: obStore, Manifest: manifest, Receiver: rxDef, ExpectedIssuer: "wrong-issuer",
	}); !errors.Is(err, obligation.ErrReceiptInvalid) {
		t.Fatalf("mismatched ExpectedIssuer err = %v, want ErrReceiptInvalid", err)
	}
}
