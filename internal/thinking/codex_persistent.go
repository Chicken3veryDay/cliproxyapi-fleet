package thinking

import (
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
)

// codexPersistentMode is the catalog thinking mode Codex selects as the
// "persistent" reasoning effort.
const codexPersistentMode = "persistent"

// isNativeCodexPersistentDoc reports whether doc is the wire format native
// Codex sends for its persistent reasoning mode, on a Codex route to a catalog
// model that advertises that mode:
//
//	"reasoning":{"effort":"disabled","context":"all_turns"}
//	"client_metadata":{"x-codex-turn-metadata":"{\"model\":M,\"reasoning_effort\":\"persistent\",...}"}
//
// Such a request is passed through unchanged. "disabled" is never accepted as
// an effort level on its own.
func isNativeCodexPersistentDoc(doc *ojson.Doc, docValid bool, modelInfo *registry.ModelInfo, baseModel, fromFormat, providerFormat string, hasSuffix bool) bool {
	if doc == nil || !docValid || hasSuffix || providerFormat != "codex" || !isResponsesFormat(fromFormat) {
		return false
	}
	if modelInfo == nil || modelInfo.UserDefined || !modelInfo.Thinking.HasMode(codexPersistentMode) {
		return false
	}
	effort := doc.Get("reasoning.effort")
	reasoningContext := doc.Get("reasoning.context")
	if effort.Type != ojson.String || effort.String() != "disabled" || reasoningContext.Type != ojson.String || reasoningContext.String() != "all_turns" {
		return false
	}
	rawMetadata := doc.Get("client_metadata.x-codex-turn-metadata")
	if rawMetadata.Type != ojson.String {
		return false
	}
	metadata := rawMetadata.String()
	if !ojson.Valid(metadata) || !ojson.Parse(metadata).IsObject() {
		return false
	}
	metaEffort := ojson.Get(metadata, "reasoning_effort")
	metaModel := ojson.Get(metadata, "model")
	if metaEffort.Type != ojson.String || metaEffort.String() != codexPersistentMode || metaModel.Type != ojson.String {
		return false
	}
	model := strings.TrimSpace(metaModel.String())
	return model != "" && (strings.EqualFold(model, baseModel) || strings.EqualFold(model, modelInfo.ID))
}
