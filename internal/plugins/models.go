package plugins

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/GreenOnGrey/nabu-core/internal/apperr"
	"github.com/GreenOnGrey/nabu-core/internal/models"
	"github.com/GreenOnGrey/nabu-core/internal/platform/agent"
	"github.com/GreenOnGrey/nabu-core/internal/platform/httpx"
)

// ModelResolver resolves a model connection and its description for the plugin
// model gateway. *models.Service implements it.
type ModelResolver interface {
	Resolve(ctx context.Context, ch models.Choice) (agent.ModelSpec, string, error)
	Def(ctx context.Context, conn uuid.UUID, model string) (*agent.ModelDef, error)
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type pluginChatRequest struct {
	ConnectionID string        `json:"connectionId"`
	Model        string        `json:"model"`
	UserID       string        `json:"userId,omitempty"`
	ThinkingOff  bool          `json:"thinkingOff"`
	System       string        `json:"system"`
	User         string        `json:"user"`
	Messages     []chatMessage `json:"messages"`
	JSON         bool          `json:"json"`
	Temperature  *float64      `json:"temperature"`
	MaxTokens    int           `json:"maxTokens"`
}

type pluginChatResponse struct {
	Text         string `json:"text"`
	Model        string `json:"model"`
	ConnectionID string `json:"connectionId"`
	Usage        struct {
		PromptTokens     int `json:"promptTokens"`
		CompletionTokens int `json:"completionTokens"`
	} `json:"usage"`
	CostUSD float64 `json:"costUsd"`
}

type pluginEmbeddingsRequest struct {
	ConnectionID string   `json:"connectionId"`
	Model        string   `json:"model"`
	UserID       string   `json:"userId,omitempty"`
	ThinkingOff  bool     `json:"thinkingOff"`
	Input        []string `json:"input"`
}

type pluginEmbeddingsResponse struct {
	Embeddings   [][]float32 `json:"embeddings"`
	Model        string      `json:"model"`
	ConnectionID string      `json:"connectionId"`
	Usage        struct {
		PromptTokens int `json:"promptTokens"`
	} `json:"usage"`
	CostUSD float64 `json:"costUsd"`
}

func (s *Service) modelRoutes(r chi.Router) {
	h := httpx.Handler
	r.Post("/models/chat", h(s.pluginChatHTTP))
	r.Post("/models/embeddings", h(s.pluginEmbeddingsHTTP))
}

func (s *Service) pluginWithModels(ctx context.Context, id string) (*Plugin, error) {
	p, err := s.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	for _, c := range p.Manifest.Capabilities {
		if c == "models" {
			return p, nil
		}
	}
	return nil, apperr.Forbidden("plugin_capability_not_declared", "the plugin does not declare the models capability").With("capability", "models")
}

func (s *Service) pluginChatHTTP(w http.ResponseWriter, r *http.Request) error {
	id := chi.URLParam(r, "id")
	if _, err := s.pluginWithModels(r.Context(), id); err != nil {
		return err
	}
	var req pluginChatRequest
	if err := httpx.Decode(r, &req); err != nil {
		return err
	}
	out, err := s.pluginChat(r.Context(), req)
	if err != nil {
		status := errorStatus(err)
		s.auditEvent(r.Context(), id, nil, false, "models.chat", nil, map[string]any{"connectionId": req.ConnectionID, "model": req.Model}, status, err.Error())
		return err
	}
	s.auditEvent(r.Context(), id, nil, false, "models.chat", nil, map[string]any{"connectionId": req.ConnectionID, "model": req.Model,
		"promptTokens": out.Usage.PromptTokens, "completionTokens": out.Usage.CompletionTokens, "costUsd": out.CostUSD}, http.StatusOK, "")
	httpx.JSON(w, http.StatusOK, out)
	return nil
}

func (s *Service) pluginEmbeddingsHTTP(w http.ResponseWriter, r *http.Request) error {
	id := chi.URLParam(r, "id")
	if _, err := s.pluginWithModels(r.Context(), id); err != nil {
		return err
	}
	var req pluginEmbeddingsRequest
	if err := httpx.Decode(r, &req); err != nil {
		return err
	}
	out, err := s.pluginEmbeddings(r.Context(), req)
	if err != nil {
		status := errorStatus(err)
		s.auditEvent(r.Context(), id, nil, false, "models.embeddings", nil, map[string]any{"connectionId": req.ConnectionID, "model": req.Model}, status, err.Error())
		return err
	}
	s.auditEvent(r.Context(), id, nil, false, "models.embeddings", nil, map[string]any{"connectionId": req.ConnectionID, "model": req.Model,
		"inputs": len(req.Input), "promptTokens": out.Usage.PromptTokens, "costUsd": out.CostUSD}, http.StatusOK, "")
	httpx.JSON(w, http.StatusOK, out)
	return nil
}

func (s *Service) resolvePluginModel(ctx context.Context, connectionID, model string) (agent.ModelSpec, string, *agent.ModelDef, error) {
	if s.Models == nil {
		return agent.ModelSpec{}, "", nil, apperr.Unavailable("model_gateway_unavailable", "the model gateway is not configured")
	}
	id, err := uuid.Parse(strings.TrimSpace(connectionID))
	if err != nil {
		return agent.ModelSpec{}, "", nil, apperr.Unprocessable("invalid_connection", "connectionId is a UUID").With("field", "connectionId")
	}
	model = strings.TrimSpace(model)
	if model == "" {
		return agent.ModelSpec{}, "", nil, apperr.Unprocessable("invalid_model", "model is required").With("field", "model")
	}
	spec, key, err := s.Models.Resolve(ctx, models.Choice{ConnectionID: id, Model: model})
	if err != nil {
		return agent.ModelSpec{}, "", nil, err
	}
	def, err := s.Models.Def(ctx, id, model)
	if err != nil {
		return agent.ModelSpec{}, "", nil, err
	}
	if def == nil {
		return agent.ModelSpec{}, "", nil, apperr.Unprocessable("invalid_model", "the model is not in the connection").With("field", "model")
	}
	return spec, key, def, nil
}

func (s *Service) pluginChat(ctx context.Context, req pluginChatRequest) (*pluginChatResponse, error) {
	spec, key, def, err := s.resolvePluginModel(ctx, req.ConnectionID, req.Model)
	if err != nil {
		return nil, err
	}
	if spec.API != "" && spec.API != "openai-completions" {
		return nil, apperr.Unprocessable("unsupported_protocol", "the connection does not speak the OpenAI chat protocol")
	}
	messages := req.Messages
	if len(messages) == 0 {
		if strings.TrimSpace(req.System) != "" {
			messages = append(messages, chatMessage{Role: "system", Content: req.System})
		}
		if strings.TrimSpace(req.User) != "" {
			messages = append(messages, chatMessage{Role: "user", Content: req.User})
		}
	}
	if len(messages) == 0 {
		return nil, apperr.Unprocessable("messages_required", "messages or system+user are required")
	}
	body := map[string]any{"model": spec.ModelID, "messages": messages}
	if req.Temperature != nil {
		body["temperature"] = *req.Temperature
	} else {
		body["temperature"] = 0.2
	}
	if req.MaxTokens > 0 {
		body["max_tokens"] = req.MaxTokens
	}
	if req.JSON {
		body["response_format"] = map[string]string{"type": "json_object"}
	}
	for k, v := range models.ThinkingBodyFor(spec, req.ThinkingOff) {
		body[k] = v
	}
	email := s.modelUserEmail(ctx, req.UserID)
	raw, err := s.callProvider(ctx, spec, key, "/chat/completions", body, email)
	if err != nil && req.JSON && strings.Contains(strings.ToLower(err.Error()), "response_format") {
		// A provider that does not know response_format is asked once more without it.
		delete(body, "response_format")
		raw, err = s.callProvider(ctx, spec, key, "/chat/completions", body, email)
	}
	if err != nil {
		return nil, err
	}
	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, apperr.New(http.StatusBadGateway, "invalid_provider_answer", "the model answer is not JSON: "+err.Error())
	}
	if len(out.Choices) == 0 {
		return nil, apperr.New(http.StatusBadGateway, "empty_provider_answer", "the model gave no answer")
	}
	resp := &pluginChatResponse{Text: out.Choices[0].Message.Content, Model: spec.ModelID, ConnectionID: spec.ConnectionID}
	resp.Usage.PromptTokens = out.Usage.PromptTokens
	resp.Usage.CompletionTokens = out.Usage.CompletionTokens
	if def != nil {
		resp.CostUSD = (float64(out.Usage.PromptTokens)*def.Cost.Input + float64(out.Usage.CompletionTokens)*def.Cost.Output) / 1e6
	}
	return resp, nil
}

func (s *Service) pluginEmbeddings(ctx context.Context, req pluginEmbeddingsRequest) (*pluginEmbeddingsResponse, error) {
	spec, key, def, err := s.resolvePluginModel(ctx, req.ConnectionID, req.Model)
	if err != nil {
		return nil, err
	}
	if spec.API != "" && spec.API != "openai-completions" {
		return nil, apperr.Unprocessable("unsupported_protocol", "the connection does not speak the OpenAI embeddings protocol")
	}
	if len(req.Input) == 0 {
		return nil, apperr.Unprocessable("input_required", "input is required")
	}
	body := map[string]any{"model": spec.ModelID, "input": req.Input}
	email := s.modelUserEmail(ctx, req.UserID)
	raw, err := s.callProvider(ctx, spec, key, "/embeddings", body, email)
	if err != nil {
		return nil, err
	}
	var out struct {
		Data []struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
		Usage struct {
			PromptTokens int `json:"prompt_tokens"`
			TotalTokens  int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, apperr.New(http.StatusBadGateway, "invalid_provider_answer", "the embeddings answer is not JSON: "+err.Error())
	}
	if len(out.Data) != len(req.Input) {
		return nil, apperr.New(http.StatusBadGateway, "invalid_provider_answer", fmt.Sprintf("embeddings: %d vectors for %d inputs", len(out.Data), len(req.Input)))
	}
	vectors := make([][]float32, len(req.Input))
	for _, d := range out.Data {
		if d.Index < 0 || d.Index >= len(vectors) || len(d.Embedding) == 0 {
			return nil, apperr.New(http.StatusBadGateway, "invalid_provider_answer", "embeddings: unexpected answer")
		}
		vectors[d.Index] = d.Embedding
	}
	resp := &pluginEmbeddingsResponse{Embeddings: vectors, Model: spec.ModelID, ConnectionID: spec.ConnectionID}
	resp.Usage.PromptTokens = out.Usage.PromptTokens
	if resp.Usage.PromptTokens == 0 {
		resp.Usage.PromptTokens = out.Usage.TotalTokens
	}
	if def != nil {
		resp.CostUSD = float64(resp.Usage.PromptTokens) * def.Cost.Input / 1e6
	}
	return resp, nil
}

// modelUserEmail resolves userId of the plugin model request to the email of
// an active user (FTR.NAB.CMN-0012 R4); unknown, archived or blocked users
// give no header instead of an error.
func (s *Service) modelUserEmail(ctx context.Context, raw string) string {
	id, err := uuid.Parse(strings.TrimSpace(raw))
	if err != nil || id == uuid.Nil {
		return ""
	}
	if s.UserEmail != nil {
		email, ok := s.UserEmail(ctx, id)
		if !ok {
			return ""
		}
		return strings.TrimSpace(email)
	}
	if s.Pool == nil {
		return ""
	}
	var email string
	if err := s.Pool.QueryRow(ctx, `SELECT email FROM users WHERE id = $1 AND created_via <> 'group' AND status NOT IN ('archived','blocked')`, id).Scan(&email); err != nil {
		return ""
	}
	return strings.TrimSpace(email)
}

func (s *Service) callProvider(ctx context.Context, spec agent.ModelSpec, key, path string, body map[string]any, email string) ([]byte, error) {
	raw, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(spec.BaseURL, "/")+path, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	if spec.SendUserEmail && strings.TrimSpace(email) != "" {
		req.Header.Set(agent.UserEmailHeader, strings.TrimSpace(email))
	}
	client := s.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Minute}
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, apperr.New(http.StatusBadGateway, "provider_unavailable", "the model provider is unavailable: "+err.Error())
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, apperr.New(http.StatusBadGateway, "provider_unavailable", "reading the model answer: "+err.Error())
	}
	if resp.StatusCode/100 != 2 {
		cause := strings.TrimSpace(string(data))
		if r := []rune(cause); len(r) > 200 {
			cause = string(r[:200])
		}
		return nil, apperr.New(http.StatusBadGateway, "provider_error", fmt.Sprintf("the model provider answered HTTP %d: %s", resp.StatusCode, cause))
	}
	return data, nil
}
