// Package plugins is the plugin platform of Nabu (FTR.NAB.PLG-0001):
// the registry of installed plugins, their manifests, API gateway, MCP tools,
// jobs and lifecycle notifications.
package plugins

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Manifest is what a plugin declares at GET /plugin/manifest.
type Manifest struct {
	ID             string      `json:"id"`
	Name           string      `json:"name"`
	Version        string      `json:"version"`
	APIVersion     string      `json:"apiVersion"`
	MinCoreVersion string      `json:"minCoreVersion,omitempty"`
	UI             UIManifest  `json:"ui"`
	MCP            MCPManifest `json:"mcp"`
	JobKinds       []JobKind   `json:"jobKinds"`
	ServiceAgents  []string    `json:"serviceAgents,omitempty"`
	Lifecycle      Lifecycle   `json:"lifecycle"`
	Capabilities   []string    `json:"capabilities,omitempty"`
	// AgentPrompt is added to the system prompt of a personal agent while the
	// plugin is enabled and granted to the user (FTR.NAB.PLG-0001).
	AgentPrompt string `json:"agentPrompt,omitempty"`
}

// UIManifest declares the UI module and its menu sections.
type UIManifest struct {
	Entry         string         `json:"entry"`
	UIKit         string         `json:"uiKit"`
	Sections      []Section      `json:"sections"`
	AdminSections []Section      `json:"adminSections"`
	Cards         []CardRenderer `json:"cards,omitempty"`
	ChatNav       []ChatSlot     `json:"chatNav,omitempty"`
	ChatContext   []ChatSlot     `json:"chatContext,omitempty"`
	ChatPage      bool           `json:"chatPage,omitempty"`
	// ProjectTopics declares that conversations with projectId belong to this
	// plugin's navigation and are hidden from the general topics list while active.
	ProjectTopics bool           `json:"projectTopics,omitempty"`
	SpaceSections []SpaceSection `json:"spaceSections,omitempty"`
}

// SpaceSection declares an extra section of the personal Space (FTR.NAB.PRJ-0001 R8).
type SpaceSection struct {
	Key      string `json:"key"`
	Root     string `json:"root"`
	LabelKey string `json:"labelKey"`
	Icon     string `json:"icon,omitempty"`
	Order    int    `json:"order,omitempty"`
	ReadOnly bool   `json:"readOnly,omitempty"`
	// EntryLabels is an internal plugin endpoint that resolves display labels
	// for top-level entries of this section: POST {"ids": [...]} -> {id: label}.
	EntryLabels string `json:"entryLabels,omitempty"`
}

// ChatSlot is a host slot declared by a plugin in the chat UI (FTR.NAB.PRJ-0001 R2, R9).
type ChatSlot struct {
	Key      string `json:"key"`
	Export   string `json:"export"`
	Before   string `json:"before,omitempty"`
	LabelKey string `json:"labelKey,omitempty"`
}

// CardRenderer is a plugin chat card exported by the UI module (FTR.NAB.DSH-0002).
type CardRenderer struct {
	Key    string `json:"key"`
	Export string `json:"export"`
}

// Section is one item of the top bar or the administration.
type Section struct {
	Key      string `json:"key"`
	Path     string `json:"path,omitempty"`
	LabelKey string `json:"labelKey"`
	Icon     string `json:"icon,omitempty"`
	Order    int    `json:"order,omitempty"`
}

// MCPManifest is the MCP endpoint of the plugin.
type MCPManifest struct {
	URL string `json:"url"`
}

// JobKind is a kind of job the plugin executes.
type JobKind struct {
	Kind        string `json:"kind"`
	TimeoutSec  int    `json:"timeoutSec,omitempty"`
	MaxAttempts int    `json:"maxAttempts,omitempty"`
}

// Lifecycle tells how the plugin handles user data.
type Lifecycle struct {
	UserData bool `json:"userData,omitempty"`
}

// Install is one plugin as the installer declares it.
type Install struct {
	ID     string
	Name   string
	URL    string
	Secret string
}

// Validate checks the manifest rules of FTR.NAB.PLG-0001.
func (m Manifest) Validate(wantID string) error {
	if m.ID == "" || m.ID != wantID {
		return fmt.Errorf("manifest id %q does not match configured id %q", m.ID, wantID)
	}
	if m.APIVersion == "" || strings.Split(m.APIVersion, ".")[0] != "1" {
		return fmt.Errorf("unsupported plugin API version %q", m.APIVersion)
	}
	if len(m.UI.Sections)+len(m.UI.AdminSections) == 0 {
		return errors.New("manifest declares no UI sections")
	}
	seen := map[string]bool{}
	for _, s := range append(append([]Section{}, m.UI.Sections...), m.UI.AdminSections...) {
		if s.Key == "" || s.LabelKey == "" {
			return errors.New("a section needs key and labelKey")
		}
		if seen[s.Key] {
			return fmt.Errorf("section %q is declared twice", s.Key)
		}
		seen[s.Key] = true
		if strings.HasPrefix(s.Path, "/") && !strings.HasPrefix(s.Path, "/plugins/") && !strings.HasPrefix(s.Path, "/admin/plugins/") {
			return fmt.Errorf("section %q has a non-plugin path %q", s.Key, s.Path)
		}
	}
	spaceKeys := map[string]bool{}
	for _, s := range m.UI.SpaceSections {
		if s.Key == "" || s.LabelKey == "" || s.Root == "" {
			return errors.New("a space section needs key, root and labelKey")
		}
		if !strings.HasPrefix(s.Root, ".") || strings.ContainsAny(s.Root, "/\\ ") || s.Root == "." || s.Root == ".." {
			return fmt.Errorf("space section %q has invalid root %q", s.Key, s.Root)
		}
		if s.EntryLabels != "" && (!strings.HasPrefix(s.EntryLabels, "/internal/") || strings.Contains(s.EntryLabels, "://") || strings.Contains(s.EntryLabels, "..")) {
			return fmt.Errorf("space section %q has invalid entryLabels endpoint %q", s.Key, s.EntryLabels)
		}
		if spaceKeys[s.Key] || seen[s.Key] {
			return fmt.Errorf("space section %q is declared twice", s.Key)
		}
		spaceKeys[s.Key] = true
	}
	if m.MCP.URL != "" && strings.Contains(m.MCP.URL, "://") {
		return errors.New("mcp.url must be a relative path")
	}
	if len(strings.TrimSpace(m.AgentPrompt)) > 8<<10 {
		return errors.New("agentPrompt is longer than 8 KiB")
	}
	return nil
}

// FetchManifest loads GET <url>/plugin/manifest.
func FetchManifest(ctx context.Context, client *http.Client, baseURL, wantID string, max int64) (Manifest, error) {
	var m Manifest
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/plugin/manifest", nil)
	if err != nil {
		return m, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return m, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return m, fmt.Errorf("manifest: HTTP %d", resp.StatusCode)
	}
	if max <= 0 {
		max = 1 << 20
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, max))
	if err != nil {
		return m, err
	}
	if err := json.Unmarshal(body, &m); err != nil {
		return m, fmt.Errorf("manifest JSON: %w", err)
	}
	if err := m.Validate(wantID); err != nil {
		return m, err
	}
	return m, nil
}

func hashSecret(secret string) string {
	if secret == "" {
		return ""
	}
	h := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(h[:])
}

func sameSecret(hash, secret string) bool {
	if hash == "" || secret == "" {
		return false
	}
	a := []byte(hash)
	b := []byte(hashSecret(secret))
	return subtle.ConstantTimeCompare(a, b) == 1
}

func timeoutOf(d time.Duration) time.Duration {
	if d <= 0 {
		return 30 * time.Second
	}
	return d
}
