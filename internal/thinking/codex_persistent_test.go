package thinking_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
	_ "github.com/router-for-me/CLIProxyAPI/v8/internal/thinking/provider/codex"
	_ "github.com/router-for-me/CLIProxyAPI/v8/internal/thinking/provider/openai"
)

// codexPersistentTurnMetadata is the x-codex-turn-metadata string native Codex
// 0.177.4 sends in client_metadata for its persistent reasoning effort.
const codexPersistentTurnMetadata = `{\"model\":\"gpt-6.3-astra\",\"reasoning_effort\":\"persistent\",\"window_id\":\"w-1\",\"turn_id\":\"t-1\",\"sandbox\":\"workspace-write\"}`

const codexPersistentBody = `{"model":"gpt-6.3-astra","instructions":"x","reasoning":{"effort":"disabled","context":"all_turns","summary":"auto"},"client_metadata":{"x-codex-window-id":"w-1","x-codex-turn-metadata":"` + codexPersistentTurnMetadata + `"},"input":[{"role":"user","content":"hi"}]}`

func codexCatalogModelInfo(t *testing.T, modes string, supportsUpdates bool) *registry.ModelInfo {
	t.Helper()
	raw := `{"id":"gpt-6.3-astra","object":"model","owned_by":"openai","type":"openai","thinking":{"levels":["low","medium","high","xhigh","max"],"modes":` + modes + `}}`
	if supportsUpdates {
		raw = strings.TrimSuffix(raw, "}") + `,"support_configuration_update":true}`
	}
	var info registry.ModelInfo
	if errUnmarshal := json.Unmarshal([]byte(raw), &info); errUnmarshal != nil {
		t.Fatalf("unmarshal catalog model: %v", errUnmarshal)
	}
	return &info
}

func TestThinkingSupportReadsCatalogModesWithoutSerializingThem(t *testing.T) {
	info := codexCatalogModelInfo(t, `["ultra","persistent"]`, false)
	if !info.Thinking.HasMode("persistent") || info.Thinking.HasMode("disabled") {
		t.Fatalf("modes = %v, want ultra and persistent", info.Thinking.Modes)
	}
	out, errMarshal := json.Marshal(info.Thinking)
	if errMarshal != nil {
		t.Fatalf("marshal thinking: %v", errMarshal)
	}
	if string(out) != `{"levels":["low","medium","high","xhigh","max"]}` {
		t.Fatalf("serialized thinking = %s", out)
	}
}

func TestApplyThinkingPassesNativeCodexPersistentThrough(t *testing.T) {
	for _, supportsUpdates := range []bool{true, false} {
		for _, format := range []string{"openai-response", "codex"} {
			info := codexCatalogModelInfo(t, `["ultra","persistent"]`, supportsUpdates)
			got, errApply := thinking.ApplyThinkingWithModelInfo([]byte(codexPersistentBody), []byte(codexPersistentBody), "gpt-6.3-astra", format, "codex", "codex", info)
			if errApply != nil {
				t.Fatalf("updates=%v from=%s: error = %v", supportsUpdates, format, errApply)
			}
			if !bytes.Equal(got, []byte(codexPersistentBody)) {
				t.Fatalf("updates=%v from=%s: body changed\n got: %s\nwant: %s", supportsUpdates, format, got, codexPersistentBody)
			}
		}
	}
}

func TestApplyThinkingNativeCodexPersistentStillValidatesUpdates(t *testing.T) {
	body := strings.Replace(codexPersistentBody, `"input":[`, `"input":[{"type":"configuration_update","reasoning":{"effort":"none"}},`, 1)
	info := codexCatalogModelInfo(t, `["ultra","persistent"]`, true)
	got, errApply := thinking.ApplyThinkingWithModelInfo([]byte(body), []byte(body), "gpt-6.3-astra", "openai-response", "codex", "codex", info)
	if errApply != nil {
		t.Fatalf("error = %v", errApply)
	}
	if effort := ojson.GetBytes(got, "reasoning.effort").String(); effort != "disabled" {
		t.Fatalf("baseline effort = %q, want disabled; body=%s", effort, got)
	}
	if effort := ojson.GetBytes(got, "input.0.reasoning.effort").String(); effort != "low" {
		t.Fatalf("update effort = %q, want low; body=%s", effort, got)
	}

	bad := strings.Replace(body, `{"effort":"none"}`, `{"effort":"disabled"}`, 1)
	if _, errApply = thinking.ApplyThinkingWithModelInfo([]byte(bad), []byte(bad), "gpt-6.3-astra", "openai-response", "codex", "codex", info); errApply == nil {
		t.Fatal("disabled configuration_update effort was accepted")
	}
}

func TestApplyThinkingRejectsNonNativeCodexPersistent(t *testing.T) {
	replace := func(old, repl string) string { return strings.Replace(codexPersistentBody, old, repl, 1) }
	for _, tc := range []struct {
		name  string
		body  string
		modes string
		from  string
		to    string
	}{
		{name: "model does not advertise persistent", body: codexPersistentBody, modes: `["ultra"]`},
		{name: "model has no modes", body: codexPersistentBody, modes: `null`},
		{name: "ordinary disabled without metadata", body: `{"model":"gpt-6.3-astra","reasoning":{"effort":"disabled","context":"all_turns"},"input":[]}`},
		{name: "ordinary disabled without context", body: replace(`,"context":"all_turns"`, ``)},
		{name: "context is not all_turns", body: replace(`"all_turns"`, `"this_turn"`)},
		{name: "metadata asks for another effort", body: replace(`\"persistent\"`, `\"xhigh\"`)},
		{name: "metadata names another model", body: replace(`\"model\":\"gpt-6.3-astra\"`, `\"model\":\"gpt-6.2-astra\"`)},
		{name: "metadata without model", body: replace(`\"model\":\"gpt-6.3-astra\",`, ``)},
		{name: "metadata is malformed", body: replace(codexPersistentTurnMetadata, `{\"reasoning_effort\":\"persistent\"`)},
		{name: "metadata is an object not a string", body: replace(`"`+codexPersistentTurnMetadata+`"`, `{"model":"gpt-6.3-astra","reasoning_effort":"persistent"}`)},
		{name: "persistent is not an effort level", body: `{"model":"gpt-6.3-astra","reasoning":{"effort":"persistent"},"input":[]}`},
		{name: "unrelated provider", body: codexPersistentBody, to: "openai"},
		{name: "chat source format", body: codexPersistentBody, from: "openai"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			modes := tc.modes
			if modes == "" {
				modes = `["ultra","persistent"]`
			}
			from, to := tc.from, tc.to
			if from == "" {
				from = "openai-response"
			}
			if to == "" {
				to = "codex"
			}
			info := codexCatalogModelInfo(t, modes, true)
			_, errApply := thinking.ApplyThinkingWithModelInfo([]byte(tc.body), []byte(tc.body), "gpt-6.3-astra", from, to, to, info)
			if errApply == nil || !strings.Contains(errApply.Error(), "not supported") {
				t.Fatalf("error = %v, want level not supported", errApply)
			}
		})
	}
}

func TestApplyThinkingCodexPersistentModelKeepsRegularEfforts(t *testing.T) {
	info := codexCatalogModelInfo(t, `["ultra","persistent"]`, true)
	regular := strings.Replace(strings.Replace(codexPersistentBody, `"effort":"disabled","context":"all_turns"`, `"effort":"xhigh"`, 1), `\"persistent\"`, `\"xhigh\"`, 1)
	got, errApply := thinking.ApplyThinkingWithModelInfo([]byte(regular), []byte(regular), "gpt-6.3-astra", "openai-response", "codex", "codex", info)
	if errApply != nil || !bytes.Equal(got, []byte(regular)) {
		t.Fatalf("regular xhigh changed: err=%v body=%s", errApply, got)
	}

	// An explicit model suffix still wins over the native persistent body.
	got, errApply = thinking.ApplyThinkingWithModelInfo([]byte(codexPersistentBody), []byte(codexPersistentBody), "gpt-6.3-astra(high)", "openai-response", "codex", "codex", info)
	if errApply != nil {
		t.Fatalf("suffix error = %v", errApply)
	}
	if effort := ojson.GetBytes(got, "reasoning.effort").String(); effort != "high" {
		t.Fatalf("suffix effort = %q, want high; body=%s", effort, got)
	}
}
