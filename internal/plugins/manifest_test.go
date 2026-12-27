package plugins

import (
	"strings"
	"testing"
)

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
	m.APIVersion = "1"
	m.AgentPrompt = "Use this plugin for charts."
	if err := m.Validate("demo"); err != nil {
		t.Fatalf("agent prompt rejected: %v", err)
	}
	m.AgentPrompt = strings.Repeat("x", 8<<10+1)
	if err := m.Validate("demo"); err == nil {
		t.Fatal("oversized agent prompt accepted")
	}
	m.AgentPrompt = ""
	m.UI.Sections = nil
	m.UI.AdminSections = []Section{{Key: "demo-admin", LabelKey: "demo.admin"}}
	m.UI.ChatPage = true
	if err := m.Validate("demo"); err != nil {
		t.Fatalf("chat page manifest rejected: %v", err)
	}
	m.UI.SpaceSections = []SpaceSection{{Key: "demo-space", Root: ".demo", LabelKey: "demo.space", EntryLabels: "https://example.test/names"}}
	if err := m.Validate("demo"); err == nil {
		t.Fatal("external entryLabels endpoint accepted")
	}
	m.UI.SpaceSections[0].EntryLabels = "/internal/v1/demo/names"
	if err := m.Validate("demo"); err != nil {
		t.Fatalf("valid entryLabels endpoint rejected: %v", err)
	}
}

func TestSecretHash(t *testing.T) {
	h := hashSecret("s3cret")
	if !sameSecret(h, "s3cret") || sameSecret(h, "other") || sameSecret("", "s3cret") {
		t.Fatal("secret comparison is broken")
	}
}
