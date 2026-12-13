// Built-in tools for personal skills (FTR.NAB.SPC-0001 R6): the agent lists,
// reads and saves .skills/own. A task run may read but not write.

package space

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/platform/mcp"
)

// SkillTools are the MCP tools of the personal skills.
func (s *Service) SkillTools() []mcp.Tool {
	return []mcp.Tool{
		{Name: "skill_list", ReadOnly: true,
			Description: "List the personal skills of the user from .skills/own and the skills of the session. A draft without SKILL.md has valid=false.",
			InputSchema: mcp.Schema(map[string]any{}),
			Handler: func(ctx context.Context, g mcp.Grant, _ json.RawMessage) (string, error) {
				own, err := s.OwnSkills(ctx, g.UserID)
				if err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				if len(own) == 0 {
					return "No personal skills.", nil
				}
				var b strings.Builder
				for _, s := range own {
					valid := "draft"
					if s.Valid {
						valid = "valid"
					}
					fmt.Fprintf(&b, "- %s (%s): %s\n", s.Name, valid, s.Description)
				}
				return b.String(), nil
			}},
		{Name: "skill_get", ReadOnly: true,
			Description: "Read SKILL.md and the file list of a personal skill from .skills/own/<name>.",
			InputSchema: mcp.Schema(map[string]any{"name": map[string]any{"type": "string"}}, "name"),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				var in struct {
					Name string `json:"name"`
				}
				if err := json.Unmarshal(args, &in); err != nil {
					return "", &mcp.ToolError{Msg: "invalid arguments"}
				}
				f, err := s.OwnSkill(ctx, g.UserID, in.Name)
				if err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				var b strings.Builder
				b.WriteString(f.Instructions)
				if len(f.Files) > 0 {
					b.WriteString("\n\nFiles:\n")
					for _, p := range f.Files {
						fmt.Fprintf(&b, "- .skills/own/%s/%s\n", in.Name, p)
					}
				}
				return b.String(), nil
			}},
		{Name: "skill_save",
			Description: "Create or update SKILL.md of a personal skill in .skills/own/<name>. " +
				"Use it only when the user asks to save or change a skill; an existing SKILL.md needs overwrite=true. " +
				"The skill is available in the next message.",
			InputSchema: mcp.Schema(map[string]any{
				"name":         map[string]any{"type": "string", "description": "kebab-case; it cannot change"},
				"description":  map[string]any{"type": "string", "description": "shown in the skill list"},
				"instructions": map[string]any{"type": "string", "description": "the body of SKILL.md"},
				"overwrite":    map[string]any{"type": "boolean", "description": "replace an existing SKILL.md"},
			}, "name", "description", "instructions"),
			Handler: func(ctx context.Context, g mcp.Grant, args json.RawMessage) (string, error) {
				if g.TaskID != uuid.Nil {
					return "", &mcp.ToolError{Msg: "skill_write_unavailable: a task run cannot change personal skills"}
				}
				var in struct {
					Name         string `json:"name"`
					Description  string `json:"description"`
					Instructions string `json:"instructions"`
					Overwrite    bool   `json:"overwrite"`
				}
				if err := json.Unmarshal(args, &in); err != nil {
					return "", &mcp.ToolError{Msg: "invalid arguments"}
				}
				if err := s.SaveOwnSkill(ctx, g.UserID, in.Name, in.Description, in.Instructions, "agent", in.Overwrite); err != nil {
					return "", &mcp.ToolError{Msg: err.Error()}
				}
				_, _, _, _ = s.OwnSkillsBundle(ctx, g.UserID)
				return "Saved .skills/own/" + in.Name + "/SKILL.md; it is available in the next message.", nil
			}},
	}
}
