package plugins

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ProjectInspectRule tells the agent to inspect existing project files before
// creating or editing one (FTR.NAB.PRJ-0001 R14, R15; qa PRJ-79).
const ProjectInspectRule = "Before creating or editing any file, inspect the existing project files first: call project_info() without projectId " +
	"to see the current project, its rights and file tree, list or search the project directory, and reuse the exact existing " +
	"path and file name instead of creating a duplicate or a file with a similar name."

// ProjectPath returns the project directory relative to the space root; an
// empty path falls back to the canonical .projects/<id> directory.
func ProjectPath(projectID, rawPath string) string {
	p := strings.Trim(strings.TrimSpace(rawPath), "/")
	if p == "" && projectID != "" {
		p = ".projects/" + projectID
	}
	return p
}

// ProjectFact is a pinned fact of a project in the agent context
// (FTR.NAB.PRJ-0001 R14, tech §3.5).
type ProjectFact struct {
	ID      string `json:"id"`
	Text    string `json:"text"`
	Version int    `json:"version"`
}

// AgentProjectContext is the project context returned by a plugin that owns
// project topics (`ui.projectTopics`) for one conversation turn.
type AgentProjectContext struct {
	ProjectID    string        `json:"projectId"`
	Name         string        `json:"name"`
	Path         string        `json:"path"`
	MountMode    string        `json:"mountMode"`
	MountStatus  string        `json:"mountStatus"`
	Instructions string        `json:"instructions"`
	PinnedFacts  []ProjectFact `json:"pinnedFacts"`
}

// ProjectAgentContext resolves the project context of a turn from the enabled
// and granted plugin that owns project topics. It does not name a concrete
// plugin: the manifest declaration `ui.projectTopics` is the contract.
// An unreachable or missing context is not fatal: the turn works without it.
func (s *Service) ProjectAgentContext(ctx context.Context, uid, pid uuid.UUID) *AgentProjectContext {
	if !s.Enabled || pid == uuid.Nil {
		return nil
	}
	var granted map[string]bool
	if s.Access != nil {
		ps, err := s.Access.Plugins(ctx, uid)
		if err != nil {
			return nil
		}
		granted = ps
	}
	list, err := s.List(ctx)
	if err != nil {
		return nil
	}
	for i := range list {
		p := &list[i]
		if !p.Enabled || p.Status == "incompatible" || !p.Manifest.UI.ProjectTopics {
			continue
		}
		if granted != nil && !granted[p.ID] {
			continue
		}
		var out AgentProjectContext
		endpoint := "/internal/v1/projects/" + pid.String() + "/agent-context"
		if status, err := s.callJSONAs(ctx, p, uid, http.MethodGet, endpoint, nil, &out, 3*time.Second); status == http.StatusOK && err == nil {
			if strings.TrimSpace(out.ProjectID) == "" {
				out.ProjectID = pid.String()
			}
			return &out
		}
	}
	return nil
}
