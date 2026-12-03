package openai

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
)

func TestCodexModelsFiltersToCodexProviderOnly(t *testing.T) {
	gin.SetMode(gin.TestMode)
	modelRegistry := registry.GetGlobalRegistry()

	const (
		codexClient  = "codex-models-filter-codex"
		claudeClient = "codex-models-filter-claude"
		devinClient  = "codex-models-filter-devin"
		xaiClient    = "codex-models-filter-xai"
		compatClient = "codex-models-filter-compat"
	)
	modelRegistry.RegisterClient(codexClient, "codex", []*registry.ModelInfo{
		{ID: "codex-filter-gpt-6.2-sol", OwnedBy: "openai"},
		{ID: "codex-filter-gpt-6.2-astra", OwnedBy: "openai"},
	})
	modelRegistry.RegisterClient(claudeClient, "claude", []*registry.ModelInfo{
		{ID: "codex-filter-claude-fable-5-2", OwnedBy: "anthropic"},
	})
	modelRegistry.RegisterClient(devinClient, "devin", []*registry.ModelInfo{
		{ID: "devin/codex-filter-gpt-6-2-sol", OwnedBy: "devin"},
	})
	modelRegistry.RegisterClient(xaiClient, "xai", []*registry.ModelInfo{
		{ID: "codex-filter-grok-4.7", OwnedBy: "xai"},
	})
	modelRegistry.RegisterClient(compatClient, "openai-compatibility", []*registry.ModelInfo{
		{ID: "ff/codex-filter-free", OwnedBy: "openai-compatibility"},
	})
	t.Cleanup(func() {
		modelRegistry.UnregisterClient(codexClient)
		modelRegistry.UnregisterClient(claudeClient)
		modelRegistry.UnregisterClient(devinClient)
		modelRegistry.UnregisterClient(xaiClient)
		modelRegistry.UnregisterClient(compatClient)
	})

	handler := NewOpenAIAPIHandler(handlers.NewBaseAPIHandlers(&config.SDKConfig{}, nil))
	engine := gin.New()
	engine.GET("/v1/codex/models", handler.CodexModels)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/codex/models?client_version=0.172.0", nil)
	engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	var payload struct {
		Models []struct {
			Slug string `json:"slug"`
		} `json:"models"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}

	found := make(map[string]bool, len(payload.Models))
	for _, m := range payload.Models {
		found[m.Slug] = true
	}
	for _, want := range []string{"codex-filter-gpt-6.2-sol", "codex-filter-gpt-6.2-astra"} {
		if !found[want] {
			t.Errorf("missing expected codex model %q in response", want)
		}
	}
	for _, forbidden := range []string{
		"codex-filter-claude-fable-5-2",
		"devin/codex-filter-gpt-6-2-sol",
		"codex-filter-grok-4.7",
		"ff/codex-filter-free",
	} {
		if found[forbidden] {
			t.Errorf("non-codex model %q leaked into /v1/codex/models", forbidden)
		}
	}
}
