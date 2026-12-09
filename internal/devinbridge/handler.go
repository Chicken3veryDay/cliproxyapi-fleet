package devinbridge

import (
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	log "github.com/sirupsen/logrus"
)

const (
	maxRequestBodyBytes = 256 << 10
	defaultWaitTimeout  = 10 * time.Minute
	maxWaitTimeout      = time.Hour
)

// Handler serves the /v1/devin routes. The bridge starts the first time the
// config enables it and follows config reloads afterwards.
type Handler struct {
	mu        sync.Mutex
	statePath string
	opts      Options
	bridge    *Bridge
	enabled   bool
	startErr  error
}

// NewHandler returns a handler for cfg. statePath is used when the config
// does not set devin-bridge.state-file.
func NewHandler(cfg *config.Config, defaultStatePath string, opts Options) *Handler {
	h := &Handler{statePath: defaultStatePath, opts: opts}
	h.UpdateConfig(cfg)
	return h
}

// UpdateConfig applies a reloaded config.
func (h *Handler) UpdateConfig(cfg *config.Config) {
	if cfg == nil {
		return
	}
	dc := cfg.DevinBridge
	h.mu.Lock()
	defer h.mu.Unlock()
	h.enabled = dc.Enabled
	if h.bridge != nil {
		h.bridge.UpdateConfig(dc, cfg.ProxyURL)
		return
	}
	if !dc.Enabled {
		return
	}
	path := h.statePath
	if dc.StateFile != "" {
		path = dc.StateFile
	}
	b, errNew := New(dc, cfg.ProxyURL, path, h.opts)
	if errNew != nil {
		h.startErr = errNew
		log.WithError(errNew).Error("devin bridge: start failed")
		return
	}
	h.bridge, h.startErr = b, nil
	log.Infof("devin bridge: enabled with %d org(s), state in %s", len(dc.ActiveOrgs()), path)
}

// Close stops the bridge.
func (h *Handler) Close() {
	h.mu.Lock()
	b := h.bridge
	h.mu.Unlock()
	if b != nil {
		b.Close()
	}
}

// Register attaches the routes to a group that already runs the proxy's auth middleware.
func (h *Handler) Register(g *gin.RouterGroup) {
	g.GET("/health", h.with(h.health))
	g.GET("/orgs", h.with(h.orgs))
	g.POST("/orgs/resume", h.with(h.resumeAllOrgs))
	g.POST("/orgs/:name/resume", h.with(h.resumeOrg))
	g.POST("/halt", h.with(h.halt))
	g.POST("/resume", h.with(h.resume))
	g.GET("/queue", h.with(h.queue))
	g.DELETE("/queue/:ticket", h.with(h.cancelTicket))
	g.GET("/sessions", h.with(h.list))
	g.POST("/sessions", h.with(h.create))
	g.GET("/sessions/:id", h.with(h.detail))
	g.POST("/sessions/:id/message", h.with(h.message))
	g.DELETE("/sessions/:id", h.with(h.terminate))
	g.POST("/refresh-token", h.with(h.refreshToken))
	g.POST("/chat/completions", h.with(h.chatCompletionsRoute))
}

func (h *Handler) with(fn func(*gin.Context, *Bridge)) gin.HandlerFunc {
	return func(c *gin.Context) {
		h.mu.Lock()
		enabled, b, startErr := h.enabled, h.bridge, h.startErr
		h.mu.Unlock()
		_, authenticated := c.Get("accessProvider")
		switch {
		case !authenticated:
			// The proxy lets every request through when no client API keys are
			// configured; never expose Devin sessions that way.
			c.JSON(http.StatusForbidden, gin.H{"detail": "the devin bridge needs client API keys (access.api-keys) and a valid key on the request"})
		case !enabled:
			c.JSON(http.StatusNotFound, gin.H{"detail": "devin bridge is disabled (devin-bridge.enabled)"})
		case b == nil:
			detail := "devin bridge failed to start"
			if startErr != nil {
				detail += ": " + startErr.Error()
			}
			c.JSON(http.StatusServiceUnavailable, gin.H{"detail": detail})
		default:
			fn(c, b)
		}
	}
}

func writeError(c *gin.Context, e *apiError) {
	if e.Retryable {
		c.Header("x-should-retry", "true")
	}
	if e.RetryAfter > 0 {
		c.Header("Retry-After", strconv.Itoa(int(e.RetryAfter.Seconds())+1))
	}
	body := gin.H{"detail": e.Detail}
	for k, v := range e.Extra {
		body[k] = v
	}
	c.JSON(e.Status, body)
}

func writeRaw(c *gin.Context, status int, body []byte) {
	c.Data(status, "application/json", body)
}

// readJSONBody reads a JSON object body; an empty body is {}.
func readJSONBody(c *gin.Context) ([]byte, *apiError) {
	data, errRead := io.ReadAll(io.LimitReader(c.Request.Body, maxRequestBodyBytes+1))
	if errRead != nil {
		return nil, newAPIError(http.StatusBadRequest, "read body: "+errRead.Error())
	}
	if len(data) > maxRequestBodyBytes {
		return nil, newAPIError(http.StatusRequestEntityTooLarge, "body too large")
	}
	if len(data) == 0 {
		return []byte(`{}`), nil
	}
	if !json.Valid(data) || !ojson.ParseBytes(data).IsObject() {
		return nil, newAPIError(http.StatusBadRequest, "body must be a JSON object")
	}
	return data, nil
}

func (h *Handler) health(c *gin.Context, b *Bridge) {
	c.JSON(http.StatusOK, b.Health(c.Request.Context()))
}

func (h *Handler) orgs(c *gin.Context, b *Bridge) {
	c.JSON(http.StatusOK, b.OrgsStatus(c.Request.Context()))
}

func (h *Handler) queue(c *gin.Context, b *Bridge) {
	c.JSON(http.StatusOK, gin.H{"queued": b.Tickets()})
}

func (h *Handler) cancelTicket(c *gin.Context, b *Bridge) {
	id, errParse := strconv.ParseInt(c.Param("ticket"), 10, 64)
	if errParse != nil {
		writeError(c, newAPIError(http.StatusBadRequest, "invalid ticket"))
		return
	}
	if errCancel := b.CancelTicket(id); errCancel != nil {
		writeError(c, errCancel)
		return
	}
	c.JSON(http.StatusOK, gin.H{"ticket": id, "detail": "cancelled"})
}

func (h *Handler) list(c *gin.Context, b *Bridge) {
	writeRaw(c, http.StatusOK, b.List(c.Request.Context()))
}

func (h *Handler) create(c *gin.Context, b *Bridge) {
	body, errBody := readJSONBody(c)
	if errBody != nil {
		writeError(c, errBody)
		return
	}
	req := ojson.ParseBytes(body)
	prompt := req.Get("prompt")
	if prompt.Type != ojson.String {
		writeError(c, newAPIError(http.StatusBadRequest, "prompt must be a non-empty string"))
		return
	}
	org := req.Get("org")
	if org.Exists() && org.Type != ojson.String && org.Type != ojson.Null {
		writeError(c, newAPIError(http.StatusBadRequest, "org must be a string"))
		return
	}
	ctx := c.Request.Context()
	if !req.Get("queue").Bool() {
		created, errCreate := b.Create(ctx, prompt.String(), org.String(), body)
		if errCreate != nil {
			writeError(c, errCreate)
			return
		}
		writeRaw(c, http.StatusCreated, created)
		return
	}
	wait := req.Get("wait").Bool()
	ticket, ch, errEnqueue := b.Enqueue(prompt.String(), org.String(), body, wait)
	if errEnqueue != nil {
		writeError(c, errEnqueue)
		return
	}
	if !wait {
		c.JSON(http.StatusAccepted, gin.H{"ticket": ticket.ID, "detail": "queued"})
		return
	}
	timeout := defaultWaitTimeout
	if secs := req.Get("wait_timeout").Int(); secs > 0 {
		timeout = min(time.Duration(secs)*time.Second, maxWaitTimeout)
	}
	res, done := b.Wait(ctx, ticket.ID, ch, timeout)
	switch {
	case !done:
		c.JSON(http.StatusAccepted, gin.H{"ticket": ticket.ID, "detail": "still queued"})
	case res.err != nil:
		writeError(c, res.err)
	default:
		writeRaw(c, http.StatusCreated, res.body)
	}
}

func (h *Handler) detail(c *gin.Context, b *Bridge) {
	data, errDetail := b.Detail(c.Request.Context(), c.Param("id"))
	if errDetail != nil {
		writeError(c, errDetail)
		return
	}
	writeRaw(c, http.StatusOK, data)
}

func (h *Handler) message(c *gin.Context, b *Bridge) {
	body, errBody := readJSONBody(c)
	if errBody != nil {
		writeError(c, errBody)
		return
	}
	msg := ojson.ParseBytes(body).Get("message")
	if msg.Type != ojson.String {
		writeError(c, newAPIError(http.StatusBadRequest, "message must be a non-empty string"))
		return
	}
	data, errMsg := b.Message(c.Request.Context(), c.Param("id"), msg.String())
	if errMsg != nil {
		writeError(c, errMsg)
		return
	}
	writeRaw(c, http.StatusOK, data)
}

func (h *Handler) terminate(c *gin.Context, b *Bridge) {
	data, errTerm := b.Terminate(c.Request.Context(), c.Param("id"))
	if errTerm != nil {
		writeError(c, errTerm)
		return
	}
	writeRaw(c, http.StatusOK, data)
}

func (h *Handler) refreshToken(c *gin.Context, b *Bridge) {
	if errRefresh := b.ManualRefresh(c.Request.Context()); errRefresh != nil {
		writeError(c, errRefresh)
		return
	}
	c.JSON(http.StatusOK, gin.H{"detail": "token refreshed"})
}

func (h *Handler) halt(c *gin.Context, b *Bridge) {
	body, errBody := readJSONBody(c)
	if errBody != nil {
		writeError(c, errBody)
		return
	}
	reason := ojson.ParseBytes(body).Get("reason").String()
	b.Halt(reason)
	c.JSON(http.StatusOK, gin.H{"halted": true, "detail": "devin bridge halted"})
}

func (h *Handler) resume(c *gin.Context, b *Bridge) {
	b.Resume()
	c.JSON(http.StatusOK, gin.H{"halted": false, "detail": "devin bridge resumed"})
}

func (h *Handler) resumeOrg(c *gin.Context, b *Bridge) {
	name := c.Param("name")
	if errResume := b.ResumeOrg(name); errResume != nil {
		writeError(c, errResume)
		return
	}
	c.JSON(http.StatusOK, gin.H{"org": name, "detail": "org resumed"})
}

func (h *Handler) resumeAllOrgs(c *gin.Context, b *Bridge) {
	n := b.ResumeAllOrgs()
	c.JSON(http.StatusOK, gin.H{"resumed": n, "detail": "resumed stopped orgs"})
}
