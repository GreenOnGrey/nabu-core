package plugins

import (
	"encoding/json"
	"net/http"
	"slices"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
	"github.com/GreenOnGrey/nabu-core/internal/platform/postgres"
)

// SourceCatalogItem is a personal MCP server of the catalog as the memory
// plugin administration sees it (FTR.NAB.MEM-0004 R9). The plugin owns the
// adapters; the catalog item keeps the chosen adapter and the source mark.
type SourceCatalogItem struct {
	ID         uuid.UUID `json:"id"`
	Name       string    `json:"name"`
	Title      string    `json:"title"`
	Mode       string    `json:"mode"`
	Adapter    *string   `json:"adapter"`
	CommSource bool      `json:"commSource"`
	Published  bool      `json:"published"`
	Connected  bool      `json:"connected,omitempty"`
	Tools      []string  `json:"tools,omitempty"`
}

func catalogToolNames(toolsRaw, allowedRaw []byte) []string {
	var tools []struct {
		Name string `json:"name"`
	}
	if json.Unmarshal(toolsRaw, &tools) != nil || len(tools) == 0 {
		return nil
	}
	var allowed []string
	hasList := len(allowedRaw) > 0 && string(allowedRaw) != "null" && json.Unmarshal(allowedRaw, &allowed) == nil
	names := []string{}
	for _, t := range tools {
		if t.Name == "" {
			continue
		}
		if !hasList || slices.Contains(allowed, t.Name) {
			names = append(names, t.Name)
		}
	}
	return names
}

func (s *Service) sourceRoutes(r chi.Router) {
	r.Get("/sources", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		if _, err := s.Get(r.Context(), chi.URLParam(r, "id")); err != nil {
			return err
		}
		var uid *uuid.UUID
		if v := r.URL.Query().Get("userId"); v != "" {
			id, err := uuid.Parse(v)
			if err != nil {
				return apperr.BadRequest("invalid_userId", "userId is a UUID")
			}
			uid = &id
		}
		rows, err := s.Pool.Query(r.Context(), `SELECT c.id, c.name, COALESCE(c.title,''), COALESCE(c.mode,''), c.adapter, c.comm_source, c.published,
			CASE WHEN $1::uuid IS NULL THEN false ELSE EXISTS (SELECT 1 FROM user_connections uc WHERE uc.item_id=c.id AND uc.user_id=$1) END,
			c.tools, c.allowed_tools
			FROM catalog_items c WHERE c.type = 'mcp' ORDER BY c.name`, uid)
		if err != nil {
			return err
		}
		defer rows.Close()
		items := []SourceCatalogItem{}
		for rows.Next() {
			var it SourceCatalogItem
			var toolsRaw, allowedRaw []byte
			if err := rows.Scan(&it.ID, &it.Name, &it.Title, &it.Mode, &it.Adapter, &it.CommSource, &it.Published, &it.Connected, &toolsRaw, &allowedRaw); err != nil {
				return err
			}
			it.Tools = catalogToolNames(toolsRaw, allowedRaw)
			items = append(items, it)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"items": items})
		return nil
	}))
	r.Patch("/sources/{itemId}", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		if _, err := s.Get(r.Context(), chi.URLParam(r, "id")); err != nil {
			return err
		}
		itemID, err := uuid.Parse(chi.URLParam(r, "itemId"))
		if err != nil {
			return apperr.BadRequest("invalid_id", "itemId is a UUID")
		}
		var in struct {
			Adapter    *string `json:"adapter"`
			CommSource *bool   `json:"commSource"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			return err
		}
		var typ string
		var mode, cur *string
		var marked bool
		err = s.Pool.QueryRow(r.Context(), `SELECT type, mode, adapter, comm_source FROM catalog_items WHERE id = $1`, itemID).
			Scan(&typ, &mode, &cur, &marked)
		if postgres.IsNoRows(err) {
			return apperr.NotFound("not_found", "catalog item not found")
		}
		if err != nil {
			return err
		}
		if in.Adapter != nil {
			if *in.Adapter == "" {
				cur = nil
			} else {
				v := *in.Adapter
				cur = &v
			}
		}
		if in.CommSource != nil {
			marked = *in.CommSource
		}
		if marked && (cur == nil || typ != "mcp" || mode == nil || *mode != "personal") {
			return apperr.Conflict("comm_adapter_missing", "only a personal MCP server with an adapter can be a source of communications")
		}
		if _, err := s.Pool.Exec(r.Context(), `UPDATE catalog_items SET adapter = $2, comm_source = $3, updated_at = now() WHERE id = $1`,
			itemID, cur, marked); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	}))
}
