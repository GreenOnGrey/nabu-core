// HTTP of the personal skills and of the space settings (FTR.NAB.SPC-0001
// R7, R12): the site creates and edits .skills/own, the administration sets
// the TTL and runs a cleanup with a preview.

package space

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

type skillInput struct {
	Name         string `json:"name"`
	Description  string `json:"description"`
	Instructions string `json:"instructions"`
	Overwrite    bool   `json:"overwrite"`
}

// SkillRoutes mounts /space/skills.
func (s *Service) SkillRoutes(r chi.Router) {
	r.Get("/space/skills", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		list, err := s.OwnSkills(r.Context(), p.UserID)
		if err != nil {
			return err
		}
		httpx.JSON(w, 200, map[string]any{"items": list})
		return nil
	}))
	r.Post("/space/skills", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		var in skillInput
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		if err := s.checkOwnName(r, in.Name); err != nil {
			return err
		}
		if err := s.SaveOwnSkill(r.Context(), p.UserID, in.Name, in.Description, in.Instructions, "user", in.Overwrite); err != nil {
			return err
		}
		_, _, _, _ = s.OwnSkillsBundle(r.Context(), p.UserID)
		httpx.JSON(w, 201, map[string]any{"path": OwnDir + "/" + in.Name + "/SKILL.md"})
		return nil
	}))
	r.Put("/space/skills/{name}", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		var in skillInput
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		name := chi.URLParam(r, "name")
		if err := s.SaveOwnSkill(r.Context(), p.UserID, name, in.Description, in.Instructions, "user", true); err != nil {
			return err
		}
		_, _, _, _ = s.OwnSkillsBundle(r.Context(), p.UserID)
		httpx.JSON(w, 200, map[string]any{"path": OwnDir + "/" + name + "/SKILL.md"})
		return nil
	}))
	r.Get("/space/skills/{name}", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		p, err := httpx.MustPrincipal(r)
		if err != nil {
			return err
		}
		f, err := s.OwnSkill(r.Context(), p.UserID, chi.URLParam(r, "name"))
		if err != nil {
			return err
		}
		httpx.JSON(w, 200, f)
		return nil
	}))
}

func (s *Service) checkOwnName(r *http.Request, name string) error {
	if !ownNameRe.MatchString(name) {
		return apperr.Unprocessable("invalid_skill_name", "the skill name is lower-case words with dashes").With("field", "name")
	}
	var n int
	_ = s.Pool.QueryRow(r.Context(), `SELECT count(*) FROM catalog_items
		WHERE published AND type IN ('skill','context') AND skills @> jsonb_build_array($1::text)`, name).Scan(&n)
	if n > 0 {
		return apperr.Conflict("skill_name_taken", "a catalog skill has the same name")
	}
	return nil
}

// AdminRoutes mounts /admin/api/v1/settings/space.
func (s *Service) AdminRoutes(r chi.Router) {
	r.Get("/settings/space", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		if _, err := httpx.MustPrincipal(r); err != nil {
			return err
		}
		httpx.JSON(w, 200, s.Retention(r.Context()))
		return nil
	}))
	r.Put("/settings/space", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		if _, err := httpx.MustPrincipal(r); err != nil {
			return err
		}
		var in Retention
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		out, err := s.SetRetention(r.Context(), in)
		if err != nil {
			return err
		}
		httpx.JSON(w, 200, out)
		return nil
	}))
	r.Post("/settings/space/cleanup", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		if _, err := httpx.MustPrincipal(r); err != nil {
			return err
		}
		var in struct {
			Categories []string `json:"categories"`
			DryRun     bool     `json:"dryRun"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		if len(in.Categories) == 0 {
			in.Categories = []string{"output", "other", "bundles"}
		}
		out, err := s.Cleanup(r.Context(), s.Retention(r.Context()), in.Categories, in.DryRun)
		if err != nil {
			return err
		}
		httpx.JSON(w, 200, out)
		return nil
	}))
}
