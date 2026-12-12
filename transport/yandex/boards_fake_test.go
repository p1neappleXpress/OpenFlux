package yandex

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// ---- доска своего изготовления ----
//
// От транспорта зависят только HTTP, которым гость авторизуется, и один
// socket.io (EIO=4) сервер, который отвечает на каждое событие и ретранслит
// modify-objects остальным - как настоящий. Здесь он делает и то, что
// настоящий делает не всегда: отвечает RATE_LIMITED, не отвечает вовсе,
// теряет событие.

type fakeGuest struct {
	name    string
	part    string // the participant hash its events carry
	conn    *websocket.Conn
	writeMu sync.Mutex
	sent    int             // modify-objects so far
	limited map[string]bool // object hashes already answered RATE_LIMITED
}

type fakeBoard struct {
	srv    *httptest.Server
	hash   string
	mu     sync.Mutex
	guests map[string]*fakeGuest

	// How it misbehaves; set before a guest comes in.
	limitEvery int  // every n-th modify-objects of a guest is first answered RATE_LIMITED (0: never)
	silent     bool // data events are relayed but never answered
	deafAfter  int  // ... answered only up to this many per guest (-1: always answered)
	refuseOver int  // an event whose value is longer than this is refused for good (0: never)
	dropValue  bool // a drop-objects that carries a value is refused

	modified, dropped, dropsWithValue int
	relayed                           map[string]int // object hash -> times relayed
	dropSeen                          []map[string]interface{}
}

func newFakeBoard(t *testing.T) *fakeBoard {
	b := &fakeBoard{hash: "0123456789abcdef0123456789abcdef", guests: map[string]*fakeGuest{},
		deafAfter: -1, relayed: map[string]int{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/whiteboard/", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("board")) })
	mux.HandleFunc("/api", b.api)
	mux.HandleFunc("/socket.io/", b.socket)
	b.srv = httptest.NewServer(mux)
	t.Cleanup(b.srv.Close)
	return b
}

func (b *fakeBoard) url() string { return b.srv.URL + "/whiteboard/?hash=" + b.hash }

func (b *fakeBoard) api(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Action  string `json:"action"`
		Content string `json:"content"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	raw, _ := base64.StdEncoding.DecodeString(req.Content)
	var content struct {
		Name string `json:"name"`
	}
	_ = json.Unmarshal(raw, &content)
	switch req.Action {
	case "request-guest-token":
		b64 := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
		jwt := b64(`{"alg":"none"}`) + "." + b64(fmt.Sprintf(`{"u":"u-%s"}`, content.Name)) + ".sig"
		http.SetCookie(w, &http.Cookie{Name: "token_" + b.hash, Value: jwt, Path: "/"})
		_, _ = w.Write([]byte(`{"result":true}`))
	case "get-whiteboard-info":
		_, _ = w.Write([]byte(fmt.Sprintf(`{"presentation":{"properties":{"current_slide":"slide1"}},"socket_servers":[{"ip":%q}]}`,
			b.srv.Listener.Addr().String())))
	default:
		_, _ = w.Write([]byte(`{"error":{"code":250,"description":"Presentation not found"}}`))
	}
}

var fakeUpgrader = websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

func (b *fakeBoard) socket(w http.ResponseWriter, r *http.Request) {
	conn, err := fakeUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	g := &fakeGuest{conn: conn, limited: map[string]bool{}}
	b.write(g, `0{"sid":"1","upgrades":[],"pingInterval":25000,"pingTimeout":20000}`)
	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			b.leave(g)
			return
		}
		b.onFrame(g, string(msg))
	}
}

func (b *fakeBoard) write(g *fakeGuest, msg string) {
	g.writeMu.Lock()
	defer g.writeMu.Unlock()
	_ = g.conn.WriteMessage(websocket.TextMessage, []byte(msg))
}

func (b *fakeBoard) ack(g *fakeGuest, id, reply string) {
	b.write(g, "43"+id+"["+reply+"]")
}

func (b *fakeBoard) join(g *fakeGuest) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.guests[g.part] = g
}

func (b *fakeBoard) leave(g *fakeGuest) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if g.part != "" {
		delete(b.guests, g.part)
	}
}

// boardEvent is what the transport sends: an event of a namespace, with the
// acknowledgement id in front.
type boardEvent struct {
	ns          string
	id          string
	action      string
	operation   string
	participant string
	data        json.RawMessage
}

func (b *fakeBoard) onFrame(g *fakeGuest, msg string) {
	switch {
	case msg == "40":
		b.write(g, "40")
	case msg == "2":
		b.write(g, "3")
	case strings.HasPrefix(msg, "42"):
	default:
		return
	}
	i := strings.IndexByte(msg, '[')
	var arr []json.RawMessage
	if i < 0 || json.Unmarshal([]byte(msg[i:]), &arr) != nil || len(arr) < 2 {
		return
	}
	var ev struct {
		Action      string          `json:"action"`
		Operation   string          `json:"operation"`
		Participant string          `json:"participant"`
		Data        json.RawMessage `json:"data"`
	}
	_ = json.Unmarshal(arr[1], &ev)
	id := msg[2:i]
	switch {
	case string(arr[0]) == `"im"`:
		b.write(g, `42["subscribed",{"operation":"subscribe"}]`)
		b.ack(g, id, `{"result":true}`)
	case ev.Action == "subscribe-slide-dashboard":
		g.part = ev.Participant
		b.join(g)
		b.ack(g, id, `{"participant":{"hash":`+fmt.Sprintf("%q", g.part)+`,"session":"sess1","participantHash":"c-`+g.part+`",`+
			`"creatorHash":"c-`+g.part+`","dashboard_link":{"session":"sess1","dashboard":"slide1"}}}`)
	case ev.Action == "modify-objects":
		b.modify(g, id, ev.Data)
	case ev.Action == "drop-objects":
		b.drop(g, id, ev.Data)
	default:
		b.ack(g, id, `{"result":true}`)
	}
}

// modify answers the event carrying objects, as the board is told to, and
// relays it to the other guests.
func (b *fakeBoard) modify(g *fakeGuest, id string, data json.RawMessage) {
	var d struct {
		Objects []struct {
			Hash       string                 `json:"hash"`
			Attributes map[string]interface{} `json:"_attributes_"`
		} `json:"objects"`
	}
	var list struct {
		Objects json.RawMessage `json:"objects"`
	}
	if json.Unmarshal(data, &d) != nil || json.Unmarshal(data, &list) != nil || len(d.Objects) == 0 {
		b.ack(g, id, `{"error":{"code":400,"description":"no objects"}}`)
		return
	}
	value, _ := d.Objects[0].Attributes["value"].(string)

	b.mu.Lock()
	g.sent++
	n := g.sent
	deaf := b.deafAfter >= 0 && n > b.deafAfter
	limited := b.limitEvery > 0 && n%b.limitEvery == 0 && !g.limited[d.Objects[0].Hash]
	if limited {
		g.limited[d.Objects[0].Hash] = true
	}
	b.modified++
	for _, o := range d.Objects {
		b.relayed[o.Hash]++
	}
	others := make([]*fakeGuest, 0, len(b.guests))
	for _, other := range b.guests {
		if other != g {
			others = append(others, other)
		}
	}
	b.mu.Unlock()

	switch {
	case b.silent || deaf:
	case limited:
		b.ack(g, id, `{"error":{"code":429,"securityCode":"RATE_LIMITED","description":"The allowed number of requests has been exceeded"}}`)
		return // not taken: not relayed either
	case b.refuseOver > 0 && len(value) > b.refuseOver:
		b.ack(g, id, `{"error":{"code":413,"description":"too long"}}`)
		return
	default:
		b.ack(g, id, `{"result":true}`)
	}
	for _, other := range others {
		b.write(other, `42["dashboard",{"action":"server-modify-objects","data":{"name":"","session":"sess1","objects":`+string(list.Objects)+`},"participant":`+fmt.Sprintf("%q", g.part)+`}]`)
	}
}

func (b *fakeBoard) drop(g *fakeGuest, id string, data json.RawMessage) {
	var d struct {
		Objects []map[string]interface{} `json:"objects"`
	}
	_ = json.Unmarshal(data, &d)
	withValue := 0
	for _, o := range d.Objects {
		if a, ok := o["_attributes_"].(map[string]interface{}); ok {
			if v, ok := a["value"].(string); ok && v != "" {
				withValue++
			}
		}
	}
	b.mu.Lock()
	b.dropped += len(d.Objects)
	b.dropsWithValue += withValue
	b.dropSeen = append(b.dropSeen, d.Objects...)
	b.mu.Unlock()
	if b.dropValue && withValue > 0 {
		b.ack(g, id, `{"error":{"code":400,"description":"no values in a drop"}}`)
		return
	}
	b.ack(g, id, `{"result":true}`)
}

// counts returns the board's counters.
func (b *fakeBoard) counts() (modified, dropped, dropsWithValue, events int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.modified, b.dropped, b.dropsWithValue, len(b.dropSeen)
}

// ---- гости на доске ----

// onFakeBoard starts a guest of board with the transport dialing it over
// plain HTTP, and paces at the given events a second.
func onFakeBoard(t *testing.T, board *fakeBoard, rate float64) *BoardsTransport {
	t.Helper()
	oldOrigin, oldURL, oldRate, oldBPS := boardsOrigin, boardsSocketURL, boardsRate, boardsBPS
	boardsOrigin, boardsSocketURL = board.srv.URL, "ws://%s/socket.io/?EIO=4&transport=websocket"
	boardsRate, boardsBPS = rate, 1e9
	t.Cleanup(func() { boardsOrigin, boardsSocketURL, boardsRate, boardsBPS = oldOrigin, oldURL, oldRate, oldBPS })
	tr := NewBoardsTransport(board.url(), transport.DefaultConfig())
	if err := tr.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = tr.Stop() })
	return tr
}

func waitBoardsConnected(t *testing.T, guests ...*BoardsTransport) {
	t.Helper()
	t0 := time.Now()
	for _, g := range guests {
		for !g.IsConnected() {
			if time.Since(t0) > 10*time.Second {
				t.Fatalf("a guest did not connect in 10s")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func boardPacket(i, size int) []byte {
	p := make([]byte, size)
	for j := range p {
		p[j] = byte(i*7 + j*13)
	}
	return p
}

// quickBoards shortens what the writer waits for; the cleanup restores it.
func quickBoards(t *testing.T, late, silent, limit time.Duration, window, resends int) {
	t.Helper()
	o1, o2, o3, o4, o5 := boardsAckLate, boardsAckSilent, boardsLimitWait, boardsWindow, boardsResends
	boardsAckLate, boardsAckSilent, boardsLimitWait, boardsWindow, boardsResends = late, silent, limit, window, resends
	t.Cleanup(func() {
		boardsAckLate, boardsAckSilent, boardsLimitWait, boardsWindow, boardsResends = o1, o2, o3, o4, o5
	})
}

// nextBoardPacket waits for the next packet the guest hands over.
func nextBoardPacket(t *testing.T, got <-chan []byte) []byte {
	t.Helper()
	select {
	case p := <-got:
		return p
	case <-time.After(5 * time.Second):
		t.Fatalf("no packet came through")
		return nil
	}
}
