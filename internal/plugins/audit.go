package plugins

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/ledger"
)

// auditEvent writes one plugin operation to the unified Nabu audit (FTR.NAB.PLG-0001 R10).
// The ledger masks secrets and clips arguments; plugin payloads are passed as a
// short JSON summary, never as stored content of the plugin.
func (s *Service) auditEvent(ctx context.Context, pluginID string, uid *uuid.UUID, admin bool, tool string, server *string, args any, status int, errText string) {
	if s.Ledger == nil {
		return
	}
	channel := "plugin"
	if admin {
		channel = "admin"
	}
	e := ledger.Entry{
		AgentKind: "plugin",
		Agent:     pluginID,
		UserID:    uid,
		Channel:   channel,
		Server:    server,
		Tool:      tool,
		Result:    "ok",
	}
	if status >= http.StatusBadRequest || errText != "" {
		e.Result = "error"
		if errText != "" {
			msg := errText
			e.Error = &msg
		}
	}
	raw := ""
	if args != nil {
		b, _ := json.Marshal(args)
		raw = string(b)
		s.Ledger.Audit(context.WithoutCancel(ctx), e, raw, nil)
		return
	}
	s.Ledger.Audit(context.WithoutCancel(ctx), e, "", nil)
}

func ledgerEntry(pluginID string, uid uuid.UUID, admin bool, tool string, args any, status int, errText string) ledger.Entry {
	e := ledger.Entry{AgentKind: "plugin", Agent: pluginID, UserID: &uid, Channel: "plugin", Tool: tool, Result: "ok"}
	if admin {
		e.Channel = "admin"
	}
	if status >= http.StatusBadRequest || errText != "" {
		e.Result = "error"
		if errText != "" {
			msg := errText
			e.Error = &msg
		}
	}
	if args != nil {
		b, _ := json.Marshal(args)
		m := string(b)
		e.ArgsSummary = &m
	}
	return e
}

func (s *Service) auditJob(ctx context.Context, pluginID string, uid *uuid.UUID, kind string, jobID, runID uuid.UUID, ok bool, errText string) {
	if s.Ledger == nil {
		return
	}
	status := http.StatusOK
	if !ok {
		status = http.StatusInternalServerError
	}
	s.auditEvent(ctx, pluginID, uid, false, "job."+kind, nil, map[string]any{"jobId": jobID, "runId": runID}, status, errText)
}
