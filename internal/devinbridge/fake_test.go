package devinbridge

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

type fakeSession struct {
	ID         string
	Status     string
	StatusEnum string
	Messages   []string
	// Hidden keeps the session out of list results (list lag after create).
	Hidden bool
}

type webappCall struct {
	OrgID   string
	Token   string
	Header  http.Header
	Body    string
	Session string
}

// fakeDevin serves the v1 API and the webapp endpoints for several orgs.
type fakeDevin struct {
	t   *testing.T
	srv *httptest.Server

	mu          sync.Mutex
	keyOrg      map[string]string // api key -> org name
	orgIDName   map[string]string // org id -> org name
	sessions    map[string][]*fakeSession
	validToken  string
	webappCalls []webappCall
	messages    []string // "org:session:text"
	terminated  []string

	listFailures   atomic.Int32 // next N list calls return 500
	createFailures atomic.Int32 // next N webapp creates return 500
	listCalls      atomic.Int32
	createCalls    atomic.Int32
	messageCalls   atomic.Int32
	detailCalls    atomic.Int32
	hideNew        bool
	driftCreate    bool
	// lostCreates: next N creates are stored but answered 502 (lost response).
	lostCreates atomic.Int32
	// conflictOnDuplicate answers a repeated devin_id with 409 instead of 200.
	conflictOnDuplicate bool
	// lostMessages: next N messages are stored but answered 502.
	lostMessages atomic.Int32
	// failedMessages: next N messages are refused with 502 and not stored.
	failedMessages atomic.Int32
	// detailFailures: next N session reads return 502.
	detailFailures atomic.Int32
	// outageOnLostMessage makes session reads fail (N times) once a message response is lost.
	outageOnLostMessage int32
}

func newFakeDevin(t *testing.T) *fakeDevin {
	f := &fakeDevin{
		t:          t,
		keyOrg:     map[string]string{"key-a": "org-a", "key-b": "org-b"},
		orgIDName:  map[string]string{"org-aaa": "org-a", "org-bbb": "org-b"},
		sessions:   map[string][]*fakeSession{},
		validToken: "auth1_good",
	}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeDevin) addSession(org, id, statusEnum string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sessions[org] = append(f.sessions[org], &fakeSession{ID: id, StatusEnum: statusEnum})
}

func (f *fakeDevin) setStatus(org, id, statusEnum string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range f.sessions[org] {
		if s.ID == id {
			s.StatusEnum = statusEnum
		}
	}
}

func (f *fakeDevin) bridgeConfig() config.DevinBridgeConfig {
	return config.DevinBridgeConfig{
		Enabled:       true,
		BaseURL:       f.srv.URL,
		WebappBaseURL: f.srv.URL,
		WebappToken:   f.validToken,
		CDPURL:        "http://127.0.0.1:1",
		Orgs: []config.DevinBridgeOrg{
			{Name: "org-a", OrgID: "org-aaa", APIKey: "key-a"},
			{Name: "org-b", OrgID: "org-bbb", APIKey: "key-b"},
		},
	}
}

func writeFakeJSON(w http.ResponseWriter, status int, v any) {
	data, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func (f *fakeDevin) serve(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	if strings.HasPrefix(path, "/api/") {
		f.serveWebapp(w, r)
		return
	}
	org, ok := f.keyOrg[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
	if !ok {
		writeFakeJSON(w, http.StatusUnauthorized, map[string]string{"detail": "bad key"})
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && path == "/v1/sessions":
		f.listCalls.Add(1)
		if f.listFailures.Load() > 0 {
			f.listFailures.Add(-1)
			writeFakeJSON(w, http.StatusInternalServerError, map[string]string{"detail": "boom"})
			return
		}
		out := []map[string]any{}
		for _, s := range f.sessions[org] {
			if s.Hidden {
				continue
			}
			out = append(out, map[string]any{"session_id": s.ID, "status": s.Status, "status_enum": s.StatusEnum})
		}
		writeFakeJSON(w, http.StatusOK, map[string]any{"sessions": out})
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/v1/session/"):
		f.detailCalls.Add(1)
		if f.detailFailures.Load() > 0 {
			f.detailFailures.Add(-1)
			writeFakeJSON(w, http.StatusBadGateway, map[string]string{"detail": "down"})
			return
		}
		id := strings.TrimPrefix(path, "/v1/session/")
		for _, s := range f.sessions[org] {
			if s.ID == id {
				msgs := []map[string]string{}
				for _, m := range s.Messages {
					msgs = append(msgs, map[string]string{"type": "user_message", "message": m})
				}
				writeFakeJSON(w, http.StatusOK, map[string]any{"session_id": s.ID, "status_enum": s.StatusEnum, "messages": msgs})
				return
			}
		}
		writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "not found"})
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/v1/session/") && strings.HasSuffix(path, "/message"):
		f.messageCalls.Add(1)
		id := strings.TrimSuffix(strings.TrimPrefix(path, "/v1/session/"), "/message")
		body, _ := io.ReadAll(r.Body)
		text := ojson.GetBytes(body, "message").String()
		if f.failedMessages.Load() > 0 {
			f.failedMessages.Add(-1)
			writeFakeJSON(w, http.StatusBadGateway, map[string]string{"detail": "busy"})
			return
		}
		for _, s := range f.sessions[org] {
			if s.ID == id {
				s.Messages = append(s.Messages, text)
				f.messages = append(f.messages, org+":"+id+":"+text)
				if f.lostMessages.Load() > 0 {
					f.lostMessages.Add(-1)
					f.detailFailures.Store(f.outageOnLostMessage)
					writeFakeJSON(w, http.StatusBadGateway, map[string]string{"detail": "lost"})
					return
				}
				writeFakeJSON(w, http.StatusOK, map[string]any{})
				return
			}
		}
		writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "not found"})
	case r.Method == http.MethodDelete && strings.HasPrefix(path, "/v1/sessions/"):
		id := strings.TrimPrefix(path, "/v1/sessions/")
		for _, s := range f.sessions[org] {
			if s.ID == id {
				s.StatusEnum = "terminated"
				f.terminated = append(f.terminated, org+":"+id)
				writeFakeJSON(w, http.StatusOK, map[string]string{"detail": "terminated"})
				return
			}
		}
		writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "not found"})
	default:
		writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route " + path})
	}
}

func (f *fakeDevin) serveWebapp(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	var body []byte
	if r.Method == http.MethodPost && r.URL.Path == "/api/sessions" {
		f.createCalls.Add(1)
		body, _ = io.ReadAll(r.Body)
		f.webappCalls = append(f.webappCalls, webappCall{OrgID: r.Header.Get("x-cog-org-id"), Token: token, Header: r.Header.Clone(), Body: string(body), Session: ojson.GetBytes(body, "devin_id").String()})
	}
	if token != f.validToken {
		writeFakeJSON(w, http.StatusUnauthorized, map[string]string{"detail": "expired"})
		return
	}
	org, ok := f.orgIDName[r.Header.Get("x-cog-org-id")]
	if !ok {
		writeFakeJSON(w, http.StatusForbidden, map[string]string{"detail": "unknown org"})
		return
	}
	switch {
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/limit-suspended-sessions"):
		writeFakeJSON(w, http.StatusOK, map[string]any{"sessions": []any{}, "can_restart_now": true})
	case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
		id := ojson.GetBytes(body, "devin_id").String()
		if f.createFailures.Load() > 0 {
			f.createFailures.Add(-1)
			writeFakeJSON(w, http.StatusBadGateway, map[string]string{"detail": "upstream hiccup"})
			return
		}
		if f.driftCreate {
			writeFakeJSON(w, http.StatusOK, map[string]any{"ok": true})
			return
		}
		// The same devin_id sent twice is the same session (client-picked id).
		for _, s := range f.sessions[org] {
			if s.ID == id {
				if f.conflictOnDuplicate {
					writeFakeJSON(w, http.StatusConflict, map[string]string{"detail": "session already exists"})
					return
				}
				writeFakeJSON(w, http.StatusOK, map[string]any{"devin_id": id, "is_new_session": false})
				return
			}
		}
		f.sessions[org] = append(f.sessions[org], &fakeSession{ID: id, StatusEnum: "working", Messages: []string{ojson.GetBytes(body, "user_message").String()}, Hidden: f.hideNew})
		if f.lostCreates.Load() > 0 {
			f.lostCreates.Add(-1)
			writeFakeJSON(w, http.StatusBadGateway, map[string]string{"detail": "lost"})
			return
		}
		writeFakeJSON(w, http.StatusOK, map[string]any{"devin_id": id, "is_new_session": true})
	default:
		writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route"})
	}
}

// fakeChrome serves the DevTools /json list and a websocket that answers
// Runtime.evaluate with the given localStorage value.
func fakeChrome(t *testing.T, value string) *httptest.Server {
	t.Helper()
	return fakeChromeWithWSHost(t, value, "")
}

// fakeChromeWithWSHost advertises debugger URLs on wsHost (empty: its own host).
func fakeChromeWithWSHost(t *testing.T, value, wsHost string) *httptest.Server {
	t.Helper()
	return fakeChromeTabs(t, value, wsHost, []string{"https://example.com", "https://app.devin.ai/org/org-a"})
}

// fakeChromeTabs lists one page tab per URL; every tab answers with value.
func fakeChromeTabs(t *testing.T, value, wsHost string, tabs []string) *httptest.Server {
	t.Helper()
	upgrader := websocket.Upgrader{}
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/json/version":
			writeFakeJSON(w, http.StatusOK, map[string]string{
				"Browser":    "HeadlessChrome/159.0.7700.12",
				"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/159.0.7700.12 Safari/537.36",
			})
		case "/json":
			ws := "ws" + strings.TrimPrefix(srv.URL, "http") + "/devtools/page/1"
			if wsHost != "" {
				ws = "ws://" + wsHost + "/devtools/page/1"
			}
			list := []map[string]string{{"type": "service_worker", "url": "https://app.devin.ai/sw.js", "webSocketDebuggerUrl": ws}}
			for _, tab := range tabs {
				list = append(list, map[string]string{"type": "page", "url": tab, "webSocketDebuggerUrl": ws})
			}
			writeFakeJSON(w, http.StatusOK, list)
		case "/devtools/page/1":
			conn, errUp := upgrader.Upgrade(w, r, nil)
			if errUp != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			_, msg, errRead := conn.ReadMessage()
			if errRead != nil {
				return
			}
			id := ojson.GetBytes(msg, "id").Int()
			// An unrelated event first: the client must skip it.
			_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"method":"Runtime.consoleAPICalled","params":{}}`))
			reply, _ := json.Marshal(map[string]any{"id": id, "result": map[string]any{"result": map[string]any{"type": "string", "value": value}}})
			_ = conn.WriteMessage(websocket.TextMessage, reply)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}
