package plugins

import "testing"

func TestManifestValidate(t *testing.T) {
	m := Manifest{ID: "demo", Name: "Demo", Version: "1.0.0", APIVersion: "1",
		UI: UIManifest{Entry: "/plugins/demo/ui/remoteEntry.js", UIKit: "1.30.1",
			Sections: []Section{{Key: "demo", LabelKey: "demo.title"}}}}
	if err := m.Validate("demo"); err != nil {
		t.Fatalf("valid manifest rejected: %v", err)
	}
	if err := m.Validate("other"); err == nil {
		t.Fatal("id mismatch accepted")
	}
	m.UI.Sections[0].Path = "/memory"
	if err := m.Validate("demo"); err == nil {
		t.Fatal("non-plugin path accepted")
	}
	m.UI.Sections[0].Path = ""
	m.APIVersion = "2"
	if err := m.Validate("demo"); err == nil {
		t.Fatal("unsupported api version accepted")
	}
}

func TestSecretHash(t *testing.T) {
	h := hashSecret("s3cret")
	if !sameSecret(h, "s3cret") || sameSecret(h, "other") || sameSecret("", "s3cret") {
		t.Fatal("secret comparison is broken")
	}
}
