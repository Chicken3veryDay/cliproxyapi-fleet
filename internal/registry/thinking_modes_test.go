package registry

import (
	"testing"

	"github.com/MoeForge/moego/ojson"
)

func TestModelsCatalogLoadsThinkingModes(t *testing.T) {
	t.Cleanup(func() {
		if errLoad := loadModelsFromBytes(embeddedModelsJSON, "embed"); errLoad != nil {
			t.Fatalf("restore embedded catalog: %v", errLoad)
		}
	})
	doc := ojson.NewDoc(embeddedModelsJSON)
	entry := `{"id":"gpt-6.3-astra","object":"model","owned_by":"openai","type":"openai","display_name":"GPT-6.3 Astra","thinking":{"levels":["low","medium","high","xhigh","max"],"modes":["ultra","persistent"]}}`
	for _, section := range []string{"codex-plus", "codex-pro"} {
		if errSet := doc.SetRaw(section+".-1", entry); errSet != nil {
			t.Fatalf("append %s catalog entry: %v", section, errSet)
		}
	}
	if errLoad := loadModelsFromBytes(doc.Bytes(), "test"); errLoad != nil {
		t.Fatalf("load catalog: %v", errLoad)
	}

	var found *ModelInfo
	for _, model := range GetCodexPlusModels() {
		if model.ID == "gpt-6.3-astra" {
			found = model
		}
	}
	if found == nil || !found.Thinking.HasMode("persistent") {
		t.Fatalf("GetCodexPlusModels() gpt-6.3-astra = %+v, want persistent mode", found)
	}
	if info := LookupModelInfo("gpt-6.3-astra", "codex"); info == nil || !info.Thinking.HasMode("persistent") {
		t.Fatalf("static LookupModelInfo() = %+v, want persistent mode", info)
	}
	// Runtime path: an auth registers its tier's catalog models.
	GetGlobalRegistry().RegisterClient("codex-modes-test", "codex", GetCodexPlusModels())
	t.Cleanup(func() { GetGlobalRegistry().UnregisterClient("codex-modes-test") })
	if info := GetGlobalRegistry().GetModelInfo("gpt-6.3-astra", "codex"); info == nil || !info.Thinking.HasMode("persistent") {
		t.Fatalf("registered GetModelInfo() = %+v, want persistent mode", info)
	}
	for _, model := range GetCodexPlusModels() {
		if model.ID == "gpt-6.2-astra" && model.Thinking.HasMode("persistent") {
			t.Fatal("persistent mode leaked to gpt-6.2-astra")
		}
	}
}

func TestModelSectionChangedDetectsThinkingModes(t *testing.T) {
	before := []*ModelInfo{{ID: "m", Thinking: &ThinkingSupport{Levels: []string{"low"}, Modes: []string{"ultra"}}}}
	after := []*ModelInfo{{ID: "m", Thinking: &ThinkingSupport{Levels: []string{"low"}, Modes: []string{"ultra", "persistent"}}}}
	if !modelSectionChanged(before, after) {
		t.Fatal("modes-only change was not detected")
	}
	if modelSectionChanged(before, before) {
		t.Fatal("identical sections reported as changed")
	}
}
