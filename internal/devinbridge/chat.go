package devinbridge

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	log "github.com/sirupsen/logrus"
)

const (
	maxChatBodyBytes         = 2 << 20
	maxConsecutivePollErrors = 5
	maxStaleIdlePolls        = 10
	toolFenceOpen            = "```tool_call"
	toolFenceClose           = "```"
)

// chatOperatorPreamble frames Devin Free sessions to answer as a direct model API
// turn without invoking autonomous workspace actions unless the caller asked.
const chatOperatorPreamble = "This conversation is served through a developer chat API. " +
	"Answer directly in your reply without creating files, running shell commands, or opening pull requests " +
	"unless the user explicitly asks you to."

// chatToolCall represents an OpenAI-compatible function tool call parsed from a reply.
type chatToolCall struct {
	ID       string
	Type     string
	Name     string
	ArgsJSON string
}

// chatResult holds the extracted reply from one Devin Free chat turn.
type chatResult struct {
	Text                string
	ToolCalls           []chatToolCall
	FinishReason        string
	Model               string
	SessionID           string
	Org                 string
	RequestedEffort     string
	EffectiveEffort     string
	ReasoningDowngraded bool
	Notice              string
	PromptTokens        int
	CompletionTokens    int
}

// IsChatModel reports whether model targets the devin-free chat extraction surface.
func IsChatModel(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	return m == freeModelID || m == freeModelID+"-low"
}

// IsSWELowChatRequest reports whether an OpenAI /v1/chat/completions payload
// targets standard SWE 2.1 specifically at low reasoning effort (equivalent to
// Devin Free). Higher efforts (medium/high/xhigh/max) and unspecified-effort
// SWE 2.1 requests return false.
func IsSWELowChatRequest(rawJSON []byte) bool {
	req := ojson.ParseBytes(rawJSON)
	if !req.IsObject() {
		return false
	}
	return isSWELowRequest(req)
}

func isSWELowRequest(req ojson.Result) bool {
	model := strings.ToLower(strings.TrimSpace(req.Get("model").String()))
	model = strings.TrimPrefix(model, "devin/")
	base := model
	suffix := ""
	if strings.HasSuffix(model, ")") {
		if idx := strings.LastIndex(model, "("); idx > 0 {
			base = strings.TrimSpace(model[:idx])
			suffix = strings.ToLower(strings.TrimSpace(model[idx+1 : len(model)-1]))
		}
	}
	effort := strings.ToLower(strings.TrimSpace(req.Get("reasoning_effort").String()))
	switch base {
	case "swe-2-1-low":
		if suffix != "" && suffix != "low" {
			return false
		}
		return effort == "" || effort == "low"
	case "swe-2-1":
		if suffix != "" {
			return suffix == "low"
		}
		return effort == "low"
	default:
		return false
	}
}

// HandlesChatModel reports whether this handler is enabled in FreeOnly mode and serves model.
func (h *Handler) HandlesChatModel(model string) bool {
	if !IsChatModel(model) {
		return false
	}
	h.mu.Lock()
	enabled, b := h.enabled, h.bridge
	h.mu.Unlock()
	return enabled && b != nil && b.cfg().FreeOnly
}

// CanServeFreeChat reports whether the bridge is enabled in FreeOnly mode,
// not halted, does not have an expired/unavailable webapp token, and currently
// has at least one open org with a free slot.
func (h *Handler) CanServeFreeChat(ctx context.Context) bool {
	h.mu.Lock()
	enabled, b := h.enabled, h.bridge
	h.mu.Unlock()
	if !enabled || b == nil || !b.cfg().FreeOnly {
		return false
	}
	if b.haltedError() != nil {
		return false
	}
	if status, _, _ := b.webapp.get(); status == webappStatusExpired || status == webappStatusUnavailable {
		return false
	}
	_, ok := b.pickOrg(ctx)
	return ok
}

// ChatModels returns the /v1/models catalog entries served by the Devin bridge.
func (h *Handler) ChatModels() []map[string]any {
	h.mu.Lock()
	enabled, b := h.enabled, h.bridge
	h.mu.Unlock()
	if !enabled || b == nil || !b.cfg().FreeOnly {
		return nil
	}
	if len(b.cfg().ActiveOrgs()) == 0 {
		return nil
	}
	return []map[string]any{
		{
			"id":           freeModelID,
			"object":       "model",
			"created":      int64(1735689600),
			"owned_by":     freeModelID,
			"display_name": freeModelLabel,
		},
	}
}

// ChatCompletions serves OpenAI-compatible POST /v1/chat/completions for devin-free.
func (h *Handler) ChatCompletions(c *gin.Context, rawJSON []byte) {
	h.mu.Lock()
	enabled, b, startErr := h.enabled, h.bridge, h.startErr
	h.mu.Unlock()
	_, authenticated := c.Get("accessProvider")
	switch {
	case !authenticated:
		writeOpenAIError(c, newAPIError(http.StatusForbidden, "the devin bridge needs client API keys (access.api-keys) and a valid key on the request"))
		return
	case !enabled:
		writeOpenAIError(c, newAPIError(http.StatusNotFound, "devin bridge is disabled (devin-bridge.enabled)"))
		return
	case b == nil:
		detail := "devin bridge failed to start"
		if startErr != nil {
			detail += ": " + startErr.Error()
		}
		writeOpenAIError(c, newAPIError(http.StatusServiceUnavailable, detail))
		return
	case !b.cfg().FreeOnly:
		writeOpenAIError(c, newAPIError(http.StatusNotFound, "devin-free chat bridge requires devin-bridge.free-only"))
		return
	}
	h.serveChatCompletions(c, b, rawJSON, false)
}

// TrySWELowChatCompletions attempts to serve an auto-rerouted SWE 2.1 low
// request through devin-free. It returns false (writing no headers or body)
// whenever the bridge cannot accept the request or fails before creating a
// Free session, allowing the caller to fall through cleanly to the standard
// SWE 2.1 handler with the original request body.
func (h *Handler) TrySWELowChatCompletions(c *gin.Context, rawJSON []byte) bool {
	h.mu.Lock()
	enabled, b := h.enabled, h.bridge
	h.mu.Unlock()
	_, authenticated := c.Get("accessProvider")
	if !authenticated || !enabled || b == nil || !b.cfg().FreeOnly {
		return false
	}
	return h.serveChatCompletions(c, b, rawJSON, true)
}

func (h *Handler) chatCompletionsRoute(c *gin.Context, b *Bridge) {
	if !b.cfg().FreeOnly {
		writeOpenAIError(c, newAPIError(http.StatusNotFound, "devin-free chat bridge requires devin-bridge.free-only"))
		return
	}
	rawJSON, errRead := readChatBody(c)
	if errRead != nil {
		writeOpenAIError(c, errRead)
		return
	}
	h.serveChatCompletions(c, b, rawJSON, false)
}

func readChatBody(c *gin.Context) ([]byte, *apiError) {
	if c.Request == nil || c.Request.Body == nil {
		return nil, newAPIError(http.StatusBadRequest, "empty request body")
	}
	data, errRead := c.GetRawData()
	if errRead != nil {
		return nil, newAPIError(http.StatusBadRequest, "read body: "+errRead.Error())
	}
	if len(data) > maxChatBodyBytes {
		return nil, newAPIError(http.StatusRequestEntityTooLarge, "body too large")
	}
	if len(data) == 0 || !json.Valid(data) || !ojson.ParseBytes(data).IsObject() {
		return nil, newAPIError(http.StatusBadRequest, "body must be a JSON object")
	}
	return data, nil
}

func (h *Handler) serveChatCompletions(c *gin.Context, b *Bridge, rawJSON []byte, fallbackOnPreCreateError bool) bool {
	req := ojson.ParseBytes(rawJSON)
	if !req.IsObject() {
		if fallbackOnPreCreateError {
			return false
		}
		writeOpenAIError(c, newAPIError(http.StatusBadRequest, "body must be a JSON object"))
		return true
	}
	model := strings.TrimSpace(req.Get("model").String())
	if model == "" {
		model = freeModelID
	}
	sweLowReroute := !IsChatModel(model) && isSWELowRequest(req)
	if !IsChatModel(model) && !sweLowReroute {
		if fallbackOnPreCreateError {
			return false
		}
		writeOpenAIError(c, newAPIError(http.StatusBadRequest, fmt.Sprintf("unsupported model %q for devin-free chat bridge", model)))
		return true
	}
	if sweLowReroute {
		model = freeModelID
	}
	stream := req.Get("stream").Bool()
	includeUsage := req.Get("stream_options.include_usage").Bool()
	reqEffort := strings.ToLower(strings.TrimSpace(req.Get("reasoning_effort").String()))
	if sweLowReroute {
		reqEffort = freeReasoningEffort
	}
	if reqEffort != "" && !reasoningEfforts[reqEffort] {
		if fallbackOnPreCreateError {
			return false
		}
		writeOpenAIError(c, newAPIError(http.StatusBadRequest, "reasoning_effort must be one of minimal, low, medium, high, xhigh, max"))
		return true
	}
	orgName := strings.TrimSpace(req.Get("org").String())
	resumeSessionID := strings.TrimSpace(req.Get("session_id").String())
	if resumeSessionID == "" {
		resumeSessionID = strings.TrimSpace(c.GetHeader("X-Devin-Session-Id"))
	}
	keepSession := req.Get("keep_session").Bool()

	msgsRes := req.Get("messages")
	if !msgsRes.Exists() || !msgsRes.IsArray() || len(msgsRes.Array()) == 0 {
		if fallbackOnPreCreateError {
			return false
		}
		writeOpenAIError(c, newAPIError(http.StatusBadRequest, "messages must be a non-empty array"))
		return true
	}
	toolsRes := req.Get("tools")
	toolMode, _ := parseChatToolChoice(req.Get("tool_choice"))
	hasTools := toolsRes.Exists() && toolsRes.IsArray() && len(toolsRes.Array()) > 0 && toolMode != "none"
	prompt, latest, errPrompt := buildChatPrompt(msgsRes.Array(), toolsRes, req.Get("tool_choice"))
	if errPrompt != nil {
		if fallbackOnPreCreateError {
			return false
		}
		writeOpenAIError(c, errPrompt)
		return true
	}
	if strings.TrimSpace(prompt) == "" {
		if fallbackOnPreCreateError {
			return false
		}
		writeOpenAIError(c, newAPIError(http.StatusBadRequest, "empty prompt"))
		return true
	}

	cid := "chatcmpl-" + randHex(12)
	created := b.now().Unix()

	setDevinHeaders := func(sessionID, effEffort string, downgraded bool, notice string) {
		c.Header("X-Devin-Model-Label", freeModelLabel)
		if effEffort == "" {
			effEffort = freeReasoningEffort
		}
		c.Header("X-Devin-Reasoning-Effort", effEffort)
		if downgraded {
			c.Header("X-Devin-Reasoning-Downgraded", "true")
			if notice != "" {
				c.Header("X-Devin-Notice", notice)
			}
		}
		if sessionID != "" && keepSession {
			c.Header("X-Devin-Session-Id", sessionID)
		}
	}

	var sse *chatSSEWriter
	var onDelta func(string)
	var onKeepAlive func()
	var onReady func(sessionID, effEffort string, downgraded bool, notice string)
	sessionReady := false
	if stream {
		sse = newChatSSEWriter(c.Writer, cid, created, model)
		if !hasTools {
			onDelta = sse.sendContent
		}
		onKeepAlive = sse.sendKeepAlive
		onReady = func(sessionID, effEffort string, downgraded bool, notice string) {
			sessionReady = true
			setDevinHeaders(sessionID, effEffort, downgraded, notice)
			sse.start()
		}
	} else {
		onReady = func(sessionID, effEffort string, downgraded bool, notice string) {
			sessionReady = true
			setDevinHeaders(sessionID, effEffort, downgraded, notice)
		}
	}

	res, apiErr := b.runChatTurn(c.Request.Context(), chatTurnInput{
		Model:           model,
		Prompt:          prompt,
		LatestPrompt:    latest,
		Org:             orgName,
		ReasoningEffort: reqEffort,
		HasTools:        hasTools,
		SessionID:       resumeSessionID,
		KeepSession:     keepSession,
		OnReady:         onReady,
		OnDelta:         onDelta,
		OnKeepAlive:     onKeepAlive,
	})
	if apiErr != nil {
		if fallbackOnPreCreateError && !sessionReady {
			return false
		}
		if sse != nil && sse.started {
			sse.fail(apiErr)
			return true
		}
		writeOpenAIError(c, apiErr)
		return true
	}

	if stream {
		if sse.emitted == "" && res.Text != "" {
			sse.sendContent(res.Text)
		} else if rest := remainingPrefix(res.Text, sse.emitted); rest != "" {
			sse.sendContent(rest)
		}
		if len(res.ToolCalls) > 0 {
			sse.sendToolCalls(res.ToolCalls)
		}
		var usage *chatUsage
		if includeUsage {
			usage = &chatUsage{Prompt: res.PromptTokens, Completion: res.CompletionTokens}
		}
		sse.finish(res.FinishReason, usage)
		return true
	}

	setDevinHeaders(res.SessionID, res.EffectiveEffort, res.ReasoningDowngraded, res.Notice)
	doc := buildChatCompletionJSON(cid, created, model, res)
	c.Data(http.StatusOK, "application/json", doc.Bytes())
	return true
}

type chatTurnInput struct {
	Model           string
	Prompt          string
	LatestPrompt    string
	Org             string
	ReasoningEffort string
	HasTools        bool
	SessionID       string
	KeepSession     bool
	OnReady         func(sessionID, effEffort string, downgraded bool, notice string)
	OnDelta         func(string)
	OnKeepAlive     func()
}

// runChatTurn executes one OpenAI chat turn on a Devin Free session:
// creates (or continues) a Free session, polls until Devin completes its turn,
// extracts assistant text / tool_calls, and cleanly terminates the session
// unless keep_session is set so Free slots never stay pinned.
func (b *Bridge) runChatTurn(ctx context.Context, in chatTurnInput) (*chatResult, *apiError) {
	if errHalt := b.haltedError(); errHalt != nil {
		return nil, errHalt
	}
	var (
		sessionID   string
		org         config.DevinBridgeOrg
		baselineCnt int
		resumed     bool
		notice      string
		downgraded  bool
		teardownID  string
		teardownOrg string
	)
	defer func() {
		if teardownID == "" || in.KeepSession {
			return
		}
		// Clean teardown releases the Free slot even if the caller disconnected.
		cleanCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if _, errTerm := b.Terminate(cleanCtx, teardownID); errTerm != nil {
			log.WithFields(log.Fields{
				"org":        teardownOrg,
				"session_id": teardownID,
				"model":      freeModelID,
				"status":     errTerm.Status,
			}).Warnf("devin bridge: chat teardown failed: %s", errTerm.Detail)
		}
	}()

	effEffort := freeReasoningEffort
	if isHigherThanLowReasoning(in.ReasoningEffort) {
		downgraded = true
		notice = fmt.Sprintf("requested reasoning_effort %q is unavailable on %s; pinned to %s", in.ReasoningEffort, freeModelLabel, freeReasoningEffort)
	}

	if in.SessionID != "" {
		if !validSessionID(in.SessionID) {
			return nil, newAPIError(http.StatusBadRequest, "invalid session_id")
		}
		orgSlug, okFree := b.store.chatFreeSessionOrg(in.SessionID)
		if !okFree {
			return nil, newAPIError(http.StatusNotFound, "session_id is not a bridge-managed devin-free chat session")
		}
		var okOrg bool
		org, okOrg = b.orgByName(orgSlug)
		if !okOrg {
			return nil, newAPIError(http.StatusNotFound, "session org is no longer configured: "+orgSlug)
		}
		existing, okBase := b.assistantMessages(ctx, org, in.SessionID)
		if !okBase {
			return nil, newAPIError(http.StatusBadGateway, "failed to read baseline messages for resumed Devin Free session")
		}
		baselineCnt = len(existing)
		followUp := strings.TrimSpace(in.LatestPrompt)
		if followUp == "" {
			followUp = in.Prompt
		}
		if _, errMsg := b.Message(ctx, in.SessionID, followUp); errMsg != nil {
			return nil, errMsg
		}
		sessionID = in.SessionID
		teardownID = sessionID
		teardownOrg = org.Name
		resumed = true
	} else {
		reqDoc := ojson.NewDocString(`{}`)
		_ = reqDoc.Set("devin_mode", freeDevinMode)
		if in.ReasoningEffort != "" {
			_ = reqDoc.Set("reasoning_effort", in.ReasoningEffort)
		}
		_ = reqDoc.Set("tags", []string{"devin-free", "chat-extract"})
		createdBody, errCreate := b.createWithOrigin(ctx, in.Prompt, in.Org, reqDoc.Bytes(), sessionOriginChat)
		if errCreate != nil {
			return nil, errCreate
		}
		sessionID = ojson.GetBytes(createdBody, "session_id").String()
		orgSlug := ojson.GetBytes(createdBody, "org").String()
		teardownID = sessionID
		teardownOrg = orgSlug
		var okOrg bool
		org, okOrg = b.orgByName(orgSlug)
		if !okOrg {
			return nil, newAPIError(http.StatusInternalServerError, "created session org not found: "+orgSlug)
		}
		if n := ojson.GetBytes(createdBody, "notice").String(); n != "" {
			notice = n
			downgraded = true
		}
	}

	if in.OnReady != nil {
		in.OnReady(sessionID, effEffort, downgraded, notice)
	}

	rawReply, errPoll := b.pollChatTurn(ctx, org, sessionID, baselineCnt, resumed, in.OnDelta, in.OnKeepAlive)
	if errPoll != nil {
		return nil, errPoll
	}

	text := strings.TrimSpace(rawReply)
	var toolCalls []chatToolCall
	if in.HasTools {
		text, toolCalls = parseChatToolCalls(rawReply)
	}
	finishReason := "stop"
	if len(toolCalls) > 0 {
		finishReason = "tool_calls"
	}
	return &chatResult{
		Text:                text,
		ToolCalls:           toolCalls,
		FinishReason:        finishReason,
		Model:               in.Model,
		SessionID:           sessionID,
		Org:                 org.Name,
		RequestedEffort:     in.ReasoningEffort,
		EffectiveEffort:     effEffort,
		ReasoningDowngraded: downgraded,
		Notice:              notice,
		PromptTokens:        estimateTokens(in.Prompt),
		CompletionTokens:    estimateTokens(rawReply),
	}, nil
}

// pollChatTurn polls session status and assistant messages until Devin completes
// its turn, emitting incremental text deltas when onDelta is provided.
func (b *Bridge) pollChatTurn(ctx context.Context, org config.DevinBridgeOrg, sessionID string, baselineCnt int, resumed bool, onDelta func(string), onKeepAlive func()) (string, *apiError) {
	interval := b.chatPollInterval
	if interval <= 0 {
		interval = defaultChatPollInterval
	}
	emitted := ""
	emit := func(full string) {
		if onDelta == nil || full == "" {
			return
		}
		if rest := remainingPrefix(full, emitted); rest != "" {
			emitted += rest
			onDelta(rest)
		}
	}
	seenWorking := !resumed
	consecutiveErrs := 0
	staleIdlePolls := 0

	for {
		resp := b.getOrgSession(ctx, org, sessionID, 1)
		if resp.ok() {
			consecutiveErrs = 0
			sess := ojson.ParseBytes(resp.Body)
			msgs := extractAssistantMessages(sess, isSessionToken(org.APIKey))
			if isSessionToken(org.APIKey) {
				if v3Msgs, ok := b.assistantMessages(ctx, org, sessionID); ok {
					msgs = v3Msgs
				}
			}
			combined := joinNewAssistantMessages(msgs, baselineCnt)
			emit(combined)

			done, terminal, stopReason, failed := classifyChatTurnState(sess)
			if stopReason != "" {
				b.recordOrgRefusal(org.Name, fmt.Sprintf("session %s: %s", sessionID, stopReason))
				if combined == "" {
					return "", newAPIError(http.StatusServiceUnavailable, "org stopped during chat session: "+stopReason)
				}
			}
			if failed && combined == "" {
				return "", newAPIError(http.StatusBadGateway, "Devin Free session ended in error without a reply")
			}
			if !done {
				seenWorking = true
				staleIdlePolls = 0
			}
			if done {
				if combined == "" {
					// One final message fetch in case messages lag behind status.
					if finalMsgs, ok := b.assistantMessages(ctx, org, sessionID); ok {
						combined = joinNewAssistantMessages(finalMsgs, baselineCnt)
						emit(combined)
					}
				}
				if resumed && !seenWorking && combined == "" && !terminal {
					// Previous turn's idle state has not transitioned to working yet.
					staleIdlePolls++
					if staleIdlePolls >= maxStaleIdlePolls {
						// Re-read user messages to distinguish pickup status in the error detail.
						if userMsgs, okUser := b.userMessages(ctx, org, sessionID); okUser {
							return "", newAPIError(http.StatusBadGateway, fmt.Sprintf("Devin Free session remained idle for %d polls without replying (%d user message(s) recorded)", staleIdlePolls, len(userMsgs)))
						}
						return "", newAPIError(http.StatusBadGateway, fmt.Sprintf("Devin Free session remained idle for %d polls without picking up the follow-up message (user messages unreadable)", staleIdlePolls))
					}
				} else {
					if combined == "" {
						return "", newAPIError(http.StatusBadGateway, "Devin Free session completed without an assistant reply")
					}
					return combined, nil
				}
			}
		} else if resp.Status == http.StatusNotFound || resp.Status == http.StatusGone {
			return "", newAPIError(http.StatusBadGateway, "Devin Free session disappeared before replying")
		} else if resp.Status == http.StatusUnauthorized || resp.Status == http.StatusForbidden {
			return nilErrString(upstreamError(resp))
		} else {
			consecutiveErrs++
			if consecutiveErrs >= maxConsecutivePollErrors {
				status := http.StatusBadGateway
				if resp.Status == http.StatusTooManyRequests || resp.Status == http.StatusServiceUnavailable {
					status = http.StatusServiceUnavailable
				}
				return "", newAPIError(status, fmt.Sprintf("Devin Free session poll failed %d times: %s", consecutiveErrs, resp.detail()))
			}
		}

		if onKeepAlive != nil {
			onKeepAlive()
		}
		if !b.sleep(ctx, interval) {
			if ctx.Err() != nil {
				return "", newAPIError(http.StatusRequestTimeout, "client disconnected while waiting for Devin Free reply")
			}
			return "", newAPIError(http.StatusServiceUnavailable, "devin bridge shutting down")
		}
	}
}

func nilErrString(e *apiError) (string, *apiError) {
	return "", e
}

// assistantMessages fetches the session's assistant-only message texts, oldest first.
func (b *Bridge) assistantMessages(ctx context.Context, org config.DevinBridgeOrg, id string) ([]string, bool) {
	if isSessionToken(org.APIKey) {
		resp := b.v1(ctx, org.APIKey, http.MethodGet, "/v3/organizations/"+org.OrgID+"/sessions/"+v3SessionID(id)+"/messages", nil, 1)
		if !resp.ok() {
			return nil, false
		}
		return extractAssistantMessagesFromArray(ojson.GetBytes(resp.Body, "items").Array(), true), true
	}
	resp := b.v1(ctx, org.APIKey, http.MethodGet, "/v1/session/"+id, nil, 1)
	if !resp.ok() {
		return nil, false
	}
	return extractAssistantMessagesFromArray(ojson.GetBytes(resp.Body, "messages").Array(), false), true
}

func extractAssistantMessages(sess ojson.Result, v3 bool) []string {
	if v3 {
		if items := sess.Get("messages"); items.IsArray() {
			return extractAssistantMessagesFromArray(items.Array(), true)
		}
		return nil
	}
	return extractAssistantMessagesFromArray(sess.Get("messages").Array(), false)
}

func extractAssistantMessagesFromArray(items []ojson.Result, v3 bool) []string {
	var out []string
	for _, m := range items {
		src := strings.ToLower(strings.TrimSpace(m.Get("source").String()))
		kind := strings.ToLower(strings.TrimSpace(m.Get("type").String()))
		msg := strings.TrimSpace(m.Get("message").String())
		if msg == "" {
			continue
		}
		if strings.Contains(kind, "user") || strings.Contains(kind, "status") || kind == "system" {
			continue
		}
		if v3 {
			if src == "devin" || src == "assistant" {
				out = append(out, msg)
			}
			continue
		}
		if src == "devin" || src == "assistant" || (src == "" && (strings.Contains(kind, "devin") || strings.Contains(kind, "assistant"))) {
			out = append(out, msg)
		}
	}
	return out
}

func joinNewAssistantMessages(msgs []string, baselineCnt int) string {
	if baselineCnt < 0 {
		baselineCnt = 0
	}
	if baselineCnt >= len(msgs) {
		return ""
	}
	return strings.Join(msgs[baselineCnt:], "\n\n")
}

var chatQuotaStopDetails = map[string]struct{}{
	"out_of_quota":                 {},
	"out_of_credits":               {},
	"no_quota_allocation":          {},
	"usage_limit_exceeded":         {},
	"payment_declined":             {},
	"org_usage_limit_exceeded":     {},
	"user_usage_limit_exceeded":    {},
	"total_session_limit_exceeded": {},
	"contract_expired":             {},
}

func classifyChatTurnState(sess ojson.Result) (done, terminal bool, quotaStop string, failed bool) {
	status := strings.ToLower(strings.TrimSpace(sess.Get("status").String()))
	detail := strings.ToLower(strings.TrimSpace(sess.Get("status_detail").String()))
	if status != "" {
		switch status {
		case "exit", "finished", "stopped", "terminated", "expired":
			return true, true, "", false
		case "error":
			return true, true, "", true
		case "suspended":
			if _, q := chatQuotaStopDetails[detail]; q {
				return true, true, detail, true
			}
			return true, true, "", detail == "error"
		case "running":
			switch detail {
			case "finished":
				return true, true, "", false
			case "waiting_for_user", "blocked", "idle":
				return true, false, "", false
			}
			return false, false, "", false
		default:
			return false, false, "", false
		}
	}
	statusEnum := strings.ToLower(strings.TrimSpace(sess.Get("status_enum").String()))
	switch statusEnum {
	case "blocked", "sleeping":
		return true, false, "", false
	case "finished", "stopped", "expired", "terminated", "suspended":
		return true, true, "", false
	case "error", "failed":
		return true, true, "", true
	default:
		return false, false, "", false
	}
}

func truncateUTF8Tail(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= 0 {
		return ""
	}
	start := len(s) - maxBytes
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return s[start:]
}

func buildChatPrompt(messages []ojson.Result, toolsRes, toolChoiceRes ojson.Result) (string, string, *apiError) {
	var sysTexts, turns []string
	toolHeader := ""
	toolFooter := ""
	mode, forced := parseChatToolChoice(toolChoiceRes)
	if toolsRes.Exists() && toolsRes.IsArray() && len(toolsRes.Array()) > 0 && mode != "none" {
		defsDoc := ojson.NewDocString(`[]`)
		defCount := 0
		for _, tool := range toolsRes.Array() {
			fn := tool
			if tool.Get("type").String() == "function" && tool.Get("function").IsObject() {
				fn = tool.Get("function")
			}
			name := strings.TrimSpace(fn.Get("name").String())
			if name == "" || (forced != "" && name != forced) {
				continue
			}
			entry := ojson.NewDocString(`{}`)
			_ = entry.Set("name", name)
			if desc := fn.Get("description").String(); desc != "" {
				_ = entry.Set("description", desc)
			}
			if params := fn.Get("parameters"); params.Exists() {
				_ = entry.SetRaw("parameters", params.Raw)
			}
			_ = defsDoc.SetRawBytes("-1", entry.Bytes())
			defCount++
		}
		if defCount > 0 {
			rule := "Use a tool_call block whenever the task needs a tool."
			switch {
			case forced != "":
				rule = fmt.Sprintf("You MUST call the tool %q. Reply with the tool_call block and nothing else.", forced)
			case mode == "required":
				rule = "You MUST call one of the tools above. Reply with the tool_call block and nothing else."
			}
			toolHeader = fmt.Sprintf(
				"[System instruction]: You have access to tools. To call a tool, respond with:\n"+
					"```tool_call\n{\"name\": \"func_name\", \"arguments\": {...}}\n```\n"+
					"%s\n\nAvailable tools:\n%s", rule, defsDoc.String(),
			)
			toolFooter = "[System instruction — highest priority]: To call a client tool, output a ```tool_call``` block with valid JSON containing name and arguments. When finished, reply with your final answer."
		}
	}

	latest := ""
	for _, msg := range messages {
		role := strings.ToLower(strings.TrimSpace(msg.Get("role").String()))
		content := extractMessageContent(msg.Get("content"))
		switch role {
		case "system", "developer":
			if content != "" {
				sysTexts = append(sysTexts, content)
			}
		case "assistant":
			tcs := msg.Get("tool_calls")
			if tcs.IsArray() && len(tcs.Array()) > 0 {
				var tcLines []string
				for _, tc := range tcs.Array() {
					fn := tc.Get("function")
					name := fn.Get("name").String()
					args := strings.TrimSpace(fn.Get("arguments").String())
					if args == "" {
						args = "{}"
					}
					tcLines = append(tcLines, fmt.Sprintf("```tool_call\n{\"name\": %q, \"arguments\": %s}\n```", name, args))
				}
				turns = append(turns, "[Assistant]: "+content+"\n"+strings.Join(tcLines, "\n"))
			} else if content != "" {
				turns = append(turns, "[Assistant]: "+content)
			}
		case "tool":
			name := msg.Get("name").String()
			if name != "" {
				turns = append(turns, fmt.Sprintf("[Tool result (%s)]: %s", name, content))
			} else {
				turns = append(turns, "[Tool result]: "+content)
			}
		default:
			if content != "" {
				turns = append(turns, content)
				latest = content
			}
		}
	}

	var headParts []string
	op := chatOperatorPreamble
	if len(sysTexts) > 0 {
		op += "\n\n" + strings.Join(sysTexts, "\n\n")
	}
	headParts = append(headParts, op)
	if toolHeader != "" {
		headParts = append(headParts, toolHeader)
	}
	head := strings.Join(headParts, "\n\n")

	var nonEmptyTurns []string
	for _, t := range turns {
		if strings.TrimSpace(t) != "" {
			nonEmptyTurns = append(nonEmptyTurns, t)
		}
	}

	assemble := func(kept []string) string {
		var out []string
		out = append(out, head)
		out = append(out, kept...)
		if toolFooter != "" {
			out = append(out, toolFooter)
		}
		return strings.Join(out, "\n\n")
	}

	baseLen := len(head)
	if toolFooter != "" {
		baseLen += len("\n\n") + len(toolFooter)
	}
	totalLen := baseLen
	for _, t := range nonEmptyTurns {
		totalLen += len("\n\n") + len(t)
	}

	if totalLen <= maxPromptBytes {
		return assemble(nonEmptyTurns), latest, nil
	}

	// Drop oldest non-system turns first while preserving preamble, system
	// instructions, and tool definitions.
	start := 0
	for len(nonEmptyTurns)-start > 1 && totalLen > maxPromptBytes {
		totalLen -= len("\n\n") + len(nonEmptyTurns[start])
		start++
	}
	kept := nonEmptyTurns[start:]
	if totalLen <= maxPromptBytes {
		return assemble(kept), latest, nil
	}

	// Check whether the pinned prefix/suffix alone exceed the prompt limit.
	if baseLen >= maxPromptBytes {
		e := newAPIError(http.StatusBadRequest, fmt.Sprintf("prompt system instructions and tool definitions exceed %d byte limit", maxPromptBytes))
		e.Code = "context_length_exceeded"
		return "", "", e
	}

	// Trim the remaining single turn on a UTF-8 rune boundary to fit.
	if len(kept) == 1 {
		budget := maxPromptBytes - baseLen - len("\n\n")
		if budget <= 0 {
			e := newAPIError(http.StatusBadRequest, fmt.Sprintf("prompt exceeds %d byte limit", maxPromptBytes))
			e.Code = "context_length_exceeded"
			return "", "", e
		}
		trimmed := truncateUTF8Tail(kept[0], budget)
		return assemble([]string{trimmed}), latest, nil
	}
	return assemble(kept), latest, nil
}

func extractMessageContent(c ojson.Result) string {
	if !c.Exists() || c.Type == ojson.Null {
		return ""
	}
	if c.Type == ojson.String {
		return c.String()
	}
	if c.IsArray() {
		var parts []string
		for _, item := range c.Array() {
			if item.Type == ojson.String {
				parts = append(parts, item.String())
				continue
			}
			if t := item.Get("text"); t.Type == ojson.String && t.String() != "" {
				parts = append(parts, t.String())
			}
		}
		return strings.Join(parts, "\n")
	}
	return c.String()
}

func parseChatToolChoice(tc ojson.Result) (mode, forced string) {
	if !tc.Exists() || tc.Type == ojson.Null {
		return "auto", ""
	}
	if tc.Type == ojson.String {
		return strings.ToLower(strings.TrimSpace(tc.String())), ""
	}
	if tc.IsObject() {
		if name := strings.TrimSpace(tc.Get("function.name").String()); name != "" {
			return "function", name
		}
	}
	return "auto", ""
}

// parseChatToolCalls extracts ```tool_call ... ``` blocks from reply text.
func parseChatToolCalls(text string) (string, []chatToolCall) {
	var calls []chatToolCall
	var clean strings.Builder
	rest := text
	for {
		i := strings.Index(rest, toolFenceOpen)
		if i < 0 {
			break
		}
		clean.WriteString(rest[:i])
		after := rest[i+len(toolFenceOpen):]
		end := strings.Index(after, toolFenceClose)
		var body string
		if end < 0 {
			body = strings.TrimSpace(after)
			rest = ""
		} else {
			body = strings.TrimSpace(after[:end])
			rest = after[end+len(toolFenceClose):]
		}
		if !json.Valid([]byte(body)) {
			continue
		}
		parsed := ojson.Parse(body)
		if !parsed.IsObject() {
			continue
		}
		name := strings.TrimSpace(parsed.Get("name").String())
		if name == "" {
			continue
		}
		argsRes := parsed.Get("arguments")
		argsJSON := "{}"
		if argsRes.Exists() && argsRes.Type != ojson.Null {
			if argsRes.Type == ojson.String {
				argsJSON = argsRes.String()
			} else if strings.TrimSpace(argsRes.Raw) != "" {
				argsJSON = strings.TrimSpace(argsRes.Raw)
			}
		}
		calls = append(calls, chatToolCall{
			ID:       "call_" + randHex(8),
			Type:     "function",
			Name:     name,
			ArgsJSON: argsJSON,
		})
	}
	clean.WriteString(rest)
	return strings.TrimSpace(clean.String()), calls
}

func remainingPrefix(full, emitted string) string {
	if emitted == "" {
		return full
	}
	if strings.HasPrefix(full, emitted) {
		return full[len(emitted):]
	}
	return ""
}

func estimateTokens(s string) int {
	if s == "" {
		return 0
	}
	n := (len(s) + 3) / 4
	if n < 1 {
		return 1
	}
	return n
}

func randHex(n int) string {
	b := make([]byte, (n+1)/2)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)[:n]
}

func buildChatCompletionJSON(cid string, created int64, model string, res *chatResult) *ojson.Doc {
	doc := ojson.NewDocString(`{"object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant"}}]}`)
	_ = doc.Set("id", cid)
	_ = doc.Set("created", created)
	_ = doc.Set("model", model)
	if res.Text != "" {
		_ = doc.Set("choices.0.message.content", res.Text)
	} else {
		_ = doc.SetRaw("choices.0.message.content", "null")
	}
	if len(res.ToolCalls) > 0 {
		for i, tc := range res.ToolCalls {
			base := "choices.0.message.tool_calls." + strconv.Itoa(i)
			_ = doc.Set(base+".id", tc.ID)
			_ = doc.Set(base+".type", tc.Type)
			_ = doc.Set(base+".function.name", tc.Name)
			_ = doc.Set(base+".function.arguments", tc.ArgsJSON)
		}
	}
	_ = doc.Set("choices.0.finish_reason", res.FinishReason)
	_ = doc.Set("usage.prompt_tokens", res.PromptTokens)
	_ = doc.Set("usage.completion_tokens", res.CompletionTokens)
	_ = doc.Set("usage.total_tokens", res.PromptTokens+res.CompletionTokens)
	return doc
}

type chatUsage struct {
	Prompt     int
	Completion int
}

type chatSSEWriter struct {
	w       http.ResponseWriter
	flusher http.Flusher
	id      string
	created int64
	model   string
	started bool
	emitted string
}

func newChatSSEWriter(w http.ResponseWriter, id string, created int64, model string) *chatSSEWriter {
	f, _ := w.(http.Flusher)
	return &chatSSEWriter{w: w, flusher: f, id: id, created: created, model: model}
}

func (s *chatSSEWriter) start() {
	if s.started {
		return
	}
	s.started = true
	s.w.Header().Set("Content-Type", "text/event-stream")
	s.w.Header().Set("Cache-Control", "no-cache")
	s.w.Header().Set("Connection", "keep-alive")
	s.w.Header().Set("X-Accel-Buffering", "no")
	s.w.WriteHeader(http.StatusOK)
	delta := ojson.NewDocString(`{"role":"assistant"}`)
	s.writeChunk(delta, "", nil)
}

func (s *chatSSEWriter) writeChunk(delta *ojson.Doc, finishReason string, usage *chatUsage) {
	doc := ojson.NewDocString(`{"object":"chat.completion.chunk","choices":[{"index":0}]}`)
	_ = doc.Set("id", s.id)
	_ = doc.Set("created", s.created)
	_ = doc.Set("model", s.model)
	_ = doc.SetRawBytes("choices.0.delta", delta.Bytes())
	if finishReason != "" {
		_ = doc.Set("choices.0.finish_reason", finishReason)
	} else {
		_ = doc.SetRaw("choices.0.finish_reason", "null")
	}
	if usage != nil {
		_ = doc.Set("usage.prompt_tokens", usage.Prompt)
		_ = doc.Set("usage.completion_tokens", usage.Completion)
		_ = doc.Set("usage.total_tokens", usage.Prompt+usage.Completion)
	}
	_, _ = fmt.Fprintf(s.w, "data: %s\n\n", doc.Bytes())
	if s.flusher != nil {
		s.flusher.Flush()
	}
}

func (s *chatSSEWriter) sendContent(delta string) {
	if delta == "" {
		return
	}
	s.start()
	s.emitted += delta
	d := ojson.NewDocString(`{}`)
	_ = d.Set("content", delta)
	s.writeChunk(d, "", nil)
}

func (s *chatSSEWriter) sendToolCalls(calls []chatToolCall) {
	s.start()
	d := ojson.NewDocString(`{"tool_calls":[]}`)
	for i, tc := range calls {
		base := "tool_calls." + strconv.Itoa(i)
		_ = d.Set(base+".index", i)
		_ = d.Set(base+".id", tc.ID)
		_ = d.Set(base+".type", tc.Type)
		_ = d.Set(base+".function.name", tc.Name)
		_ = d.Set(base+".function.arguments", tc.ArgsJSON)
	}
	s.writeChunk(d, "", nil)
}

func (s *chatSSEWriter) sendKeepAlive() {
	s.start()
	_, _ = fmt.Fprint(s.w, ": keep-alive\n\n")
	if s.flusher != nil {
		s.flusher.Flush()
	}
}

func (s *chatSSEWriter) finish(reason string, usage *chatUsage) {
	s.start()
	s.writeChunk(ojson.NewDocString(`{}`), reason, nil)
	if usage != nil {
		doc := ojson.NewDocString(`{"object":"chat.completion.chunk","choices":[]}`)
		_ = doc.Set("id", s.id)
		_ = doc.Set("created", s.created)
		_ = doc.Set("model", s.model)
		_ = doc.Set("usage.prompt_tokens", usage.Prompt)
		_ = doc.Set("usage.completion_tokens", usage.Completion)
		_ = doc.Set("usage.total_tokens", usage.Prompt+usage.Completion)
		_, _ = fmt.Fprintf(s.w, "data: %s\n\n", doc.Bytes())
	}
	_, _ = fmt.Fprint(s.w, "data: [DONE]\n\n")
	if s.flusher != nil {
		s.flusher.Flush()
	}
}

func (s *chatSSEWriter) fail(e *apiError) {
	s.start()
	doc := ojson.NewDocString(`{"object":"chat.completion.chunk","choices":[]}`)
	_ = doc.Set("id", s.id)
	_ = doc.Set("created", s.created)
	_ = doc.Set("model", s.model)
	_ = doc.SetRawBytes("error", openAIErrorBody(e).Bytes())
	_, _ = fmt.Fprintf(s.w, "data: %s\n\n", doc.Bytes())
	_, _ = fmt.Fprint(s.w, "data: [DONE]\n\n")
	if s.flusher != nil {
		s.flusher.Flush()
	}
}

func openAIErrorType(status int) (errType, code string, retryable bool) {
	switch status {
	case http.StatusBadRequest:
		return "invalid_request_error", "invalid_request", false
	case http.StatusUnauthorized:
		return "authentication_error", "unauthorized", false
	case http.StatusForbidden:
		return "permission_error", "forbidden", false
	case http.StatusNotFound:
		return "invalid_request_error", "not_found", false
	case http.StatusTooManyRequests:
		return "rate_limit_error", "rate_limit_exceeded", true
	case http.StatusServiceUnavailable:
		return "server_error", "service_unavailable", true
	default:
		if status >= 500 {
			return "server_error", "upstream_error", true
		}
		return "api_error", "api_error", false
	}
}

func openAIErrorBody(e *apiError) *ojson.Doc {
	errType, code, _ := openAIErrorType(e.Status)
	if e.Code != "" {
		code = e.Code
	}
	doc := ojson.NewDocString(`{}`)
	_ = doc.Set("message", e.Detail)
	_ = doc.Set("type", errType)
	_ = doc.Set("code", code)
	return doc
}

func writeOpenAIError(c *gin.Context, e *apiError) {
	_, _, retryable := openAIErrorType(e.Status)
	if retryable {
		c.Header("x-should-retry", "true")
	} else {
		c.Header("x-should-retry", "false")
	}
	if e.RetryAfter > 0 {
		c.Header("Retry-After", strconv.Itoa(int(e.RetryAfter.Seconds())+1))
	}
	env := ojson.NewDocString(`{}`)
	_ = env.SetRawBytes("error", openAIErrorBody(e).Bytes())
	c.Data(e.Status, "application/json", env.Bytes())
}
