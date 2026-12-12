package cupsonline

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// fakeCups stands in for cups.online: room pages, subscription tokens and a
// Centrifugo that relays cursor updates to everyone in a room. The tests run
// an exit node and a client through it end to end, and break it on purpose.
type fakeCups struct {
	srv *httptest.Server

	mu        sync.Mutex
	users     map[string]string // session cookie -> user uuid
	rooms     map[string]bool   // room uuid -> still open
	subs      map[string]map[*fakeConn]bool
	conns     map[*fakeConn]bool
	pageHits  map[string]int
	failPages map[string]int // room -> page loads still to fail with 502
	failJoins bool           // every existing room's page fails with 502; creating still works
	// redirectGone makes a closed room's page hand out a brand-new room, the
	// way cups does, instead of a 404.
	redirectGone bool
	// pack sends a ping and the push in one frame, one per line.
	pack bool
	// stall makes page loads hang until it's closed, like a dead network.
	stall                chan struct{}
	created              int
	maxCursors           int
	roundWideCoordinates bool
	// violations counts calls the live server has the room deleted for (see
	// maxCursorsPerCall); the room is closed the same way here.
	violations int
	// oldServer relays anything, the way cups did before its limits (see
	// newLiveCups).
	oldServer bool
	// quota is how many requests the live server takes from one address a
	// minute (0: as many as it gets). Over it every request is answered 429,
	// and goes on being refused for quotaBlock. refusedN counts them.
	quota     int
	reqs      []time.Time
	blockTill time.Time
	refusedN  int
	// dropEvery > 0 swallows every dropEvery-th cursor update instead of
	// relaying it, as the real server does to a room sending near its limit.
	dropEvery int
	relayed   int

	// The text channel (code.go): the room's text, its version, and the
	// largest client message the server takes (0: any) - over it the socket
	// is closed, as the live server does over 65536 bytes. codeCalls counts
	// the text changes; codeEvery drops that many change_code calls (they
	// are answered, but nothing is relayed), for the loss tests;
	// codeRefuseEvery answers that many change_code calls 429, as the live
	// server does once the address has spent its requests.
	codes           map[string]string
	versions        map[string]int
	maxFrame        int
	codeCalls       int
	codeData        int
	codeEvery       int
	codeRelayed     int
	codeRefuseEvery int
}

type fakeConn struct {
	ws *websocket.Conn
	mu sync.Mutex
}

func (c *fakeConn) send(msg string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ws.WriteMessage(websocket.TextMessage, []byte(msg))
}

func newFakeCups(t *testing.T) *fakeCups {
	f := &fakeCups{
		users:     map[string]string{},
		rooms:     map[string]bool{},
		codes:     map[string]string{},
		versions:  map[string]int{},
		subs:      map[string]map[*fakeConn]bool{},
		conns:     map[*fakeConn]bool{},
		pageHits:  map[string]int{},
		failPages: map[string]int{},
		oldServer: true,
	}
	// These tests drive the round-robin wire; stripe_test.go turns the
	// stripe back on for its own.
	t.Setenv("CUPS_STRIPE", "0")
	mux := http.NewServeMux()
	mux.HandleFunc("/live-coding/", f.page)
	mux.HandleFunc("/sub/", f.subToken)
	mux.HandleFunc("/connection/websocket", f.centrifugo)
	f.srv = httptest.NewServer(mux)

	old := baseRoomURL
	baseRoomURL = f.srv.URL + "/live-coding/"
	t.Cleanup(func() {
		baseRoomURL = old
		f.mu.Lock()
		for c := range f.conns {
			c.ws.Close()
		}
		f.mu.Unlock()
		f.srv.Close()
	})
	return f
}

// newLiveCups is the server as it has been since its cursor limits
// (08.12.2026): a call over them costs the room. The striped wire keeps to
// them; the old six-byte one is over them, so it only reaches the server
// from before, newFakeCups.
func newLiveCups(t *testing.T) *fakeCups {
	f := newFakeCups(t)
	f.oldServer = false
	return f
}

func newUUID() string {
	var b [16]byte
	rand.Read(b[:])
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (f *fakeCups) page(w http.ResponseWriter, r *http.Request) {
	var stall chan struct{}
	f.locked(func() { stall = f.stall })
	if stall != nil {
		select {
		case <-stall:
		case <-r.Context().Done():
		}
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	user := ""
	if c, err := r.Cookie("sessionid"); err == nil {
		user = f.users[c.Value]
	}
	if user == "" {
		session := newUUID()
		user = newUUID()
		f.users[session] = user
		http.SetCookie(w, &http.Cookie{Name: "sessionid", Value: session, Path: "/"})
	}
	http.SetCookie(w, &http.Cookie{Name: "csrftoken", Value: "csrf-" + user, Path: "/"})

	room := r.URL.Query().Get("room")
	if room != "" {
		f.pageHits[room]++
	}
	open, known := f.rooms[room]
	switch {
	case room != "" && (f.failJoins || f.failPages[room] > 0):
		f.failPages[room]--
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	case room == "" || (known && !open && f.redirectGone):
		room = newUUID()
		f.rooms[room] = true
		f.created++
	case !open:
		http.NotFound(w, r)
		return
	}
	fmt.Fprintf(w, `<html><head>
<meta name="centrifuge-connection-token" content="conn-%s">
<meta name="centrifuge-connection-url" content="%s/connection">
<meta name="centrifuge-subscription-token-url" content="%s/sub/">
</head><body><div data-room="{&quot;uuid&quot;: &quot;%s&quot;}" data-user="{&quot;uuid&quot;: &quot;%s&quot;}"></div></body></html>`,
		user, f.srv.URL, f.srv.URL, room, user)
}

func (f *fakeCups) subToken(w http.ResponseWriter, r *http.Request) {
	c, err := r.Cookie("csrftoken")
	if r.Method != http.MethodPost || err != nil || r.Header.Get("X-CSRFToken") != c.Value {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var body struct {
		Channel string `json:"channel"`
	}
	json.NewDecoder(r.Body).Decode(&body)
	json.NewEncoder(w).Encode(map[string]string{"token": "sub-" + body.Channel})
}

func (f *fakeCups) centrifugo(w http.ResponseWriter, r *http.Request) {
	ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	c := &fakeConn{ws: ws}
	f.mu.Lock()
	f.conns[c] = true
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		delete(f.conns, c)
		for _, s := range f.subs {
			delete(s, c)
		}
		f.mu.Unlock()
		ws.Close()
	}()

	for {
		_, raw, err := ws.ReadMessage()
		if err != nil {
			return
		}
		if string(raw) == "{}" {
			continue
		}
		f.mu.Lock()
		tooBig := f.maxFrame > 0 && len(raw) > f.maxFrame
		f.mu.Unlock()
		if tooBig {
			return // the live server hangs up on a client message over its limit
		}
		var cmd struct {
			ID        int `json:"id"`
			Connect   any `json:"connect"`
			Subscribe *struct {
				Channel string `json:"channel"`
			} `json:"subscribe"`
			RPC *struct {
				Method string `json:"method"`
				Data   struct {
					Cursors []struct {
						Row    json.Number `json:"row"`
						Column json.Number `json:"column"`
					} `json:"cursors"`
					Diff json.RawMessage `json:"diff"`
					Room string          `json:"room"`
					User string          `json:"user"`
				} `json:"data"`
			} `json:"rpc"`
		}
		if json.Unmarshal(raw, &cmd) != nil {
			return
		}
		switch {
		case cmd.Connect != nil:
			c.send(fmt.Sprintf(`{"id":%d,"connect":{"client":"x","ping":25,"pong":true}}`, cmd.ID))
		case cmd.Subscribe != nil:
			room := strings.TrimPrefix(cmd.Subscribe.Channel, "$shared_editor:room-")
			f.mu.Lock()
			open := f.rooms[room]
			if open {
				if f.subs[room] == nil {
					f.subs[room] = map[*fakeConn]bool{}
				}
				f.subs[room][c] = true
			}
			f.mu.Unlock()
			if !open {
				c.send(fmt.Sprintf(`{"id":%d,"error":{"code":103,"message":"permission denied"}}`, cmd.ID))
				continue
			}
			c.send(fmt.Sprintf(`{"id":%d,"subscribe":{}}`, cmd.ID))
		case cmd.RPC != nil:
			f.mu.Lock()
			refuse := false
			if f.quota > 0 {
				now := time.Now()
				if now.Before(f.blockTill) {
					refuse = true
				} else {
					if !f.blockTill.IsZero() {
						f.blockTill, f.reqs = time.Time{}, nil
					}
					for len(f.reqs) > 0 && now.Sub(f.reqs[0]) > quotaWindow {
						f.reqs = f.reqs[1:]
					}
					f.reqs = append(f.reqs, now)
					if len(f.reqs) > f.quota {
						refuse = true
						f.blockTill = now.Add(quotaBlock)
					}
				}
			}
			if refuse {
				f.refusedN++
			}
			f.mu.Unlock()
			if refuse {
				c.send(fmt.Sprintf(`{"id":%d,"error":{"code":429,"message":"Превышено допустимое число отправок запроса."}}`, cmd.ID))
				continue
			}
			if d := cmd.RPC.Data; cmd.RPC.Method == "shared_editor_room_info" {
				f.mu.Lock()
				code, version := f.codes[d.Room], f.versions[d.Room]
				f.mu.Unlock()
				c.send(fmt.Sprintf(`{"id":%d,"rpc":{"data":%s}}`, cmd.ID, codeJSON(d.Room, code, version)))
				continue
			}
			if d := cmd.RPC.Data; cmd.RPC.Method == "shared_editor_change_code" {
				f.changeCode(c, cmd.ID, d.Room, d.Diff)
				continue
			}
			c.send(fmt.Sprintf(`{"id":%d,"rpc":{}}`, cmd.ID))
			if d := cmd.RPC.Data; cmd.RPC.Method == "shared_editor_change_cursors" && len(d.Cursors) > 0 {
				f.mu.Lock()
				roundCoordinates := f.roundWideCoordinates
				gone := f.violations > 0 && !f.rooms[d.Room]
				limits := !f.oldServer
				f.mu.Unlock()
				if gone {
					// The live server: the room is deleted, and every call
					// of it from then on is refused.
					c.send(fmt.Sprintf(`{"id":%d,"error":{"code":403,"message":"Нет доступа для изменения данной комнаты"}}`, cmd.ID))
					continue
				}
				cursors := make([]any, len(d.Cursors))
				// Over the live server's limits a call is still answered and
				// the room deleted: nothing is relayed, the room is closed.
				over := limits && len(d.Cursors) > maxCursorsPerCall
				for i, cur := range d.Cursors {
					row, errR := cur.Row.Int64()
					col, errC := cur.Column.Int64()
					if errR != nil || errC != nil {
						c.send(fmt.Sprintf(`{"id":%d,"error":{"code":400,"message":"column must be a number"}}`, cmd.ID))
						cursors = nil
						break
					}
					if limits && (row < 0 || col < 0 || row > cursorNumberMax || col > cursorNumberMax) {
						over = true
					}
					if roundCoordinates {
						row, col = int64(float32(row)), int64(float32(col))
					}
					cursors[i] = map[string]any{"row": row, "column": col}
				}
				if over {
					f.mu.Lock()
					f.violations++
					f.rooms[d.Room] = false
					delete(f.subs, d.Room)
					f.mu.Unlock()
					cursors = nil
				}
				if cursors != nil {
					f.relay(d.Room, d.User, cursors)
				}
			}
		}
	}
}

// codeJSON is what the live server answers a text change and a room_info
// with, and what it publishes as code_update.
func codeJSON(room, code string, version int) string {
	b, _ := json.Marshal(map[string]any{"uuid": room, "code": code, "version": version, "language": nil})
	return string(b)
}

// changeCode is the live server's shared_editor_change_code: the patch is a
// string in diff-match-patch's text form and has to name the text it
// replaces; the new text is published to the room, the writer included, and
// comes back in the reply.
func (f *fakeCups) changeCode(c *fakeConn, id int, room string, diff json.RawMessage) {
	if len(diff) == 0 || diff[0] != '"' {
		c.send(fmt.Sprintf(`{"id":%d,"error":{"code":400,"message":"[ErrorDetail(string='Not a valid string.', code='invalid')]"}}`, id))
		return
	}
	var text string
	_ = json.Unmarshal(diff, &text)
	f.mu.Lock()
	code, version := f.codes[room], f.versions[room]
	f.codeCalls++
	// Only a call that carries more than it replaces loses anything: the
	// acks between are calls too, and mostly far more numerous.
	if len(text) > len(code)+64 {
		f.codeData++
	}
	drop := f.codeEvery > 0 && f.codeData%f.codeEvery == 0
	if refuse := f.codeRefuseEvery > 0 && f.codeCalls%f.codeRefuseEvery == 0; refuse {
		f.refusedN++
		f.mu.Unlock()
		c.send(fmt.Sprintf(`{"id":%d,"error":{"code":429,"message":"Превышено допустимое число отправок запроса."}}`, id))
		return
	}
	new, applies := fakeApplyPatch(code, text)
	if applies {
		version++
		f.codes[room], f.versions[room] = new, version
		if !drop {
			f.codeRelayed++
			f.publishCode(room, new, version)
		}
	}
	f.mu.Unlock()
	if !applies {
		c.send(fmt.Sprintf(`{"id":%d,"error":{"code":400,"message":"patch does not apply"}}`, id))
		return
	}
	c.send(fmt.Sprintf(`{"id":%d,"rpc":{"data":%s}}`, id, codeJSON(room, new, version)))
}

// publishCode hands the room's text to everyone in it, as code_update.
func (f *fakeCups) publishCode(room, code string, version int) {
	push, _ := json.Marshal(map[string]any{"push": map[string]any{
		"channel": "$shared_editor:room-" + room,
		"pub": map[string]any{"data": map[string]any{
			"type":    "code_update",
			"payload": json.RawMessage(codeJSON(room, code, version)),
		}},
	}})
	msg := string(push)
	if f.pack {
		msg = "{}\n" + msg
	}
	for c := range f.subs[room] {
		c.send(msg)
	}
}

// fakeApplyPatch reads the patch text the transport writes (patchReplace):
// the header, the lines of the text removed and of the text added. It takes
// only when the text removed is what the room has now, as the live server's
// patch_apply does.
func fakeApplyPatch(code, diff string) (string, bool) {
	lines := strings.Split(strings.TrimSuffix(diff, "\n"), "\n")
	if len(lines) < 1 || !strings.HasPrefix(lines[0], "@@ ") {
		return "", false
	}
	var old, next strings.Builder
	for _, l := range lines[1:] {
		if l == "" {
			continue
		}
		text, err := url.PathUnescape(l[1:])
		if err != nil {
			return "", false
		}
		switch l[0] {
		case '-':
			old.WriteString(text)
		case '+':
			next.WriteString(text)
		case ' ':
			old.WriteString(text)
			next.WriteString(text)
		default:
			return "", false
		}
	}
	return next.String(), old.String() == code
}

// relay hands a cursor update to everyone in the room, the sender included,
// the way Centrifugo does.
func (f *fakeCups) relay(room, user string, cursors []any) {
	push, _ := json.Marshal(map[string]any{"push": map[string]any{
		"channel": "$shared_editor:room-" + room,
		"pub": map[string]any{"data": map[string]any{
			"type": "cursors_update",
			"payload": map[string]any{
				"user_uuid": user,
				"cursors":   cursors,
			},
		}},
	}})
	msg := string(push)

	f.mu.Lock()
	f.maxCursors = max(f.maxCursors, len(cursors))
	f.relayed++
	if f.dropEvery > 0 && f.relayed%f.dropEvery == 0 {
		f.mu.Unlock()
		return
	}
	if f.pack {
		msg = "{}\n" + msg
	}
	var to []*fakeConn
	for c := range f.subs[room] {
		to = append(to, c)
	}
	f.mu.Unlock()
	for _, c := range to {
		c.send(msg)
	}
}

// closeRoom closes a room for good and hangs up on everyone in it.
func (f *fakeCups) closeRoom(room string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rooms[room] = false
	for c := range f.subs[room] {
		c.ws.Close()
	}
	delete(f.subs, room)
}

// dropConns hangs up on everyone in a room that stays open, like a network
// blip.
func (f *fakeCups) dropConns(room string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for c := range f.subs[room] {
		c.ws.Close()
	}
}

func (f *fakeCups) locked(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn()
}

func (f *fakeCups) hits(room string) (n int) {
	f.locked(func() { n = f.pageHits[room] })
	return
}

func (f *fakeCups) roomsCreated() (n int) {
	f.locked(func() { n = f.created })
	return
}

func (f *fakeCups) openConns() (n int) {
	f.locked(func() { n = len(f.conns) })
	return
}

// ---- helpers ----

func fastConfig() CupsonlineConfig {
	c := DefaultCupsonlineConfig()
	c.NumRooms = 3
	c.RoomCreatePause = time.Millisecond
	c.ReconnectMinDelay = 20 * time.Millisecond
	c.ReconnectMaxDelay = 200 * time.Millisecond
	c.RoomGoneRetryMin = 300 * time.Millisecond
	c.RoomGoneRetryMax = 300 * time.Millisecond
	c.WSHandshakeTimeout = 2 * time.Second
	c.StatsInterval = time.Hour
	c.SendInterval = 0 // no throttling against the in-process fake
	c.RPCInterval = 2 * time.Millisecond
	c.AckInterval = 5 * time.Millisecond
	c.RPCRate = -1 // the fake takes everything, unless a test gives it a quota
	return c
}

// quotaWindow and quotaBlock shape the request quota: so many requests a
// minute from one address, then a refusal to everything for a while.
const (
	quotaWindow = time.Minute
	quotaBlock  = 30 * time.Second
)

// refused reports how many requests the server answered 429.
func (f *fakeCups) refused() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.refusedN
}

// violated reports how many calls the live server has a room deleted for,
// and maxCursorsSeen the most cursors any one call carried.
func (f *fakeCups) violated() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.violations
}

func (f *fakeCups) maxCursorsSeen() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxCursors
}

type peer struct {
	*CupsonlineTransport
	got chan []byte
}

func startPeer(t *testing.T, url string, isClient bool, cfg CupsonlineConfig) (*peer, error) {
	tr := NewCupsonlineTransport(url, transport.DefaultConfig(), isClient)
	tr.config = cfg
	p := &peer{CupsonlineTransport: tr, got: make(chan []byte, 4096)}
	tr.Receive(func(b []byte) { p.got <- append([]byte(nil), b...) })
	t.Cleanup(func() { tr.Stop() })
	if err := tr.Start(); err != nil {
		return nil, err
	}
	return p, nil
}

func mustStart(t *testing.T, url string, isClient bool, cfg CupsonlineConfig) *peer {
	t.Helper()
	p, err := startPeer(t, url, isClient, cfg)
	if err != nil {
		t.Fatalf("start (client=%v): %v", isClient, err)
	}
	return p
}

// startPair brings up an exit node that creates the rooms and a client that
// joins them from the printed string, and waits until every channel is up.
func startPair(t *testing.T, cfg CupsonlineConfig) (exit, client *peer) {
	t.Helper()
	exit = mustStart(t, "", false, cfg)
	client = mustStart(t, packRooms(exit.RoomUUIDs()), true, cfg)
	waitFor(t, 5*time.Second, "all channels up", func() bool {
		return allConnected(exit) && allConnected(client)
	})
	return exit, client
}

func allConnected(p *peer) bool {
	for _, ws := range p.wss {
		if !ws.connected.Load() {
			return false
		}
	}
	return true
}

func roomDead(p *peer, room string) bool {
	for _, ws := range p.wss {
		if ws.roomUUID == room {
			return ws.dead.Load()
		}
	}
	return false
}

func waitFor(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// deliver keeps sending until a copy gets through: right after a room dies
// the first few can be lost, like packets on any link.
func deliver(t *testing.T, from, to *peer, payload []byte, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		from.Send(payload)
		wait := time.After(100 * time.Millisecond)
	drain:
		for {
			select {
			case got := <-to.got:
				if bytes.Equal(got, payload) {
					return
				}
			case <-wait:
				break drain
			}
		}
	}
	t.Fatalf("%q never got through", payload)
}

func next(t *testing.T, p *peer) []byte {
	t.Helper()
	select {
	case got := <-p.got:
		return got
	case <-time.After(5 * time.Second):
		t.Fatal("nothing arrived")
		return nil
	}
}

// drain discards anything already delivered to a peer, so one phase's
// leftovers don't bleed into the next.
func drain(p *peer) {
	for {
		select {
		case <-p.got:
		default:
			return
		}
	}
}

// expectSet reads len(want) payloads and checks they are exactly want as a
// multiset. Order isn't asserted: frames spread across rooms can arrive in a
// different order, and only that every one arrives intact and once matters.
func expectSet(t *testing.T, p *peer, want [][]byte) {
	t.Helper()
	remaining := make(map[string]int, len(want))
	for _, w := range want {
		remaining[string(w)]++
	}
	for range want {
		got := next(t, p)
		k := string(got)
		if remaining[k] == 0 {
			t.Fatalf("unexpected or duplicate payload of %d bytes", len(got))
		}
		remaining[k]--
	}
}

// roomsUsed counts how many of a peer's channels have sent at least one packet.
func roomsUsed(p *peer) (n int) {
	for _, ws := range p.wss {
		if ws.stats.packetsSent.Load() > 0 {
			n++
		}
	}
	return
}

// frame looks like what really reaches the transport: a codec frame (here
// the batched one, 0x02...), not an IP packet.
func frame(i int) []byte {
	return append([]byte{0x02, 0x01, byte(i >> 8), byte(i)}, bytes.Repeat([]byte{0x5a}, 100)...)
}

// ---- tests ----

func TestFramesCrossBothWays(t *testing.T) {
	newFakeCups(t)
	exit, client := startPair(t, fastConfig())

	var want [][]byte
	for i := 0; i < 100; i++ {
		f := frame(i)
		want = append(want, f)
		if err := client.Send(f); err != nil {
			t.Fatal(err)
		}
	}
	expectSet(t, exit, want)
	// Spreading is the point: 100 frames must not all funnel through one room.
	if used := roomsUsed(client); used < 2 {
		t.Fatalf("frames used only %d room(s), expected them spread", used)
	}

	exit.Send(frame(1000))
	if got := next(t, client); !bytes.Equal(got, frame(1000)) {
		t.Fatalf("reply: got %x", got[:4])
	}
}

// A room closes: the traffic it would have carried has to keep flowing through
// the rooms still up, both ways, instead of the tunnel going dark.
func TestTrafficSurvivesLosingARoom(t *testing.T) {
	f := newFakeCups(t)
	exit, client := startPair(t, fastConfig())
	deliver(t, client, exit, []byte("before-up"), 2*time.Second)
	deliver(t, exit, client, []byte("before-down"), 2*time.Second)

	gone := client.wss[0].roomUUID
	f.closeRoom(gone)
	waitFor(t, 5*time.Second, "the closed room reported on both sides", func() bool {
		return roomDead(client, gone) && roomDead(exit, gone)
	})

	// The surviving rooms still carry traffic both ways.
	deliver(t, client, exit, []byte("after-up"), 5*time.Second)
	deliver(t, exit, client, []byte("after-down"), 5*time.Second)
	if !client.IsConnected() || !exit.IsConnected() {
		t.Fatal("other rooms are up, the transport must still say connected")
	}
}

func TestClosedRoomIsProbedSlowly(t *testing.T) {
	f := newFakeCups(t)
	f.redirectGone = true // every probe makes cups hand out a new room
	cfg := fastConfig()
	cfg.RoomGoneRetryMin, cfg.RoomGoneRetryMax = 500*time.Millisecond, 500*time.Millisecond
	exit, client := startPair(t, cfg)

	room := client.wss[0].roomUUID
	f.closeRoom(room)
	waitFor(t, 5*time.Second, "room reported closed on both sides", func() bool {
		return roomDead(client, room) && roomDead(exit, room)
	})

	hits, created := f.hits(room), f.roomsCreated()
	time.Sleep(2 * time.Second)
	// Both peers probe it: at most 2 s / 500 ms + 1 each.
	if n := f.hits(room) - hits; n > 10 {
		t.Fatalf("closed room probed %d times in 2 s", n)
	}
	if n := f.roomsCreated() - created; n > 10 {
		t.Fatalf("%d rooms made by probing a closed one in 2 s", n)
	}
}

// A connection that drops comes back with the tokens it has. Loading the
// room page on every reconnect turns a flaky network into a flood of page
// loads, and that's how an IP gets rate-limited.
func TestDroppedConnectionReconnectsWithoutReloadingThePage(t *testing.T) {
	f := newFakeCups(t)
	exit, client := startPair(t, fastConfig())
	room := client.wss[0].roomUUID
	hits := f.hits(room)

	for i := 0; i < 5; i++ {
		f.dropConns(room)
		waitFor(t, 5*time.Second, "reconnect", func() bool {
			return client.wss[0].stats.reconnects.Load() > uint64(i) && allConnected(client) && allConnected(exit)
		})
	}
	if n := f.hits(room) - hits; n != 0 {
		t.Fatalf("room page loaded %d times over 5 dropped connections", n)
	}
	deliver(t, client, exit, []byte("still works"), 2*time.Second)
}

// A room the client couldn't enter at start still gets a channel and joins
// once it can. Dropping it left the exit node's traffic in it unheard.
func TestClientRetriesRoomItCouldNotEnterAtStart(t *testing.T) {
	f := newFakeCups(t)
	cfg := fastConfig()
	exit := mustStart(t, "", false, cfg)
	ids := exit.RoomUUIDs()
	f.locked(func() { f.failPages[ids[1]] = 3 })

	client := mustStart(t, packRooms(ids), true, cfg)
	if len(client.wss) != len(ids) {
		t.Fatalf("client keeps %d of %d rooms", len(client.wss), len(ids))
	}
	waitFor(t, 5*time.Second, "late room joined", func() bool { return client.wss[1].connected.Load() })
	waitFor(t, 5*time.Second, "exit node up", func() bool { return allConnected(exit) })

	// The late room must carry its share once it joins: send enough that the
	// round-robin certainly uses it, and check it did and everything arrived.
	before := exit.wss[1].stats.packetsSent.Load()
	var want [][]byte
	for i := 0; i < 12; i++ {
		p := []byte{byte(i), 0xaa}
		want = append(want, p)
		if err := exit.Send(p); err != nil {
			t.Fatal(err)
		}
	}
	expectSet(t, client, want)
	if exit.wss[1].stats.packetsSent.Load() == before {
		t.Fatal("the late room carried no traffic")
	}
}

func TestExitKeepsSavedRoomsThroughNetworkTrouble(t *testing.T) {
	f := newFakeCups(t)
	cfg := fastConfig()
	first := mustStart(t, "", false, cfg)
	ids := first.RoomUUIDs()
	packed := packRooms(ids)
	first.Stop()
	created := f.roomsCreated()

	f.locked(func() { f.failJoins = true })
	if _, err := startPeer(t, packed, false, cfg); err == nil {
		t.Fatal("exit node must refuse to start while its rooms don't answer")
	}
	if f.roomsCreated() != created {
		t.Fatal("new rooms made over a network error: the phone's string is lost")
	}

	f.locked(func() { f.failJoins = false })
	again := mustStart(t, packed, false, cfg)
	if strings.Join(again.RoomUUIDs(), ",") != strings.Join(ids, ",") || f.roomsCreated() != created {
		t.Fatal("restart with the saved string must reuse the same rooms")
	}
	again.Stop()

	for _, id := range ids {
		f.closeRoom(id)
	}
	fresh := mustStart(t, packed, false, cfg)
	if f.roomsCreated() != created+cfg.NumRooms {
		t.Fatalf("all saved rooms gone: want %d new rooms, got %d", cfg.NumRooms, f.roomsCreated()-created)
	}
	for _, id := range fresh.RoomUUIDs() {
		if strings.Contains(packed, id) {
			t.Fatal("reused a closed room")
		}
	}
}

func TestClientWithoutReachableRoomsFails(t *testing.T) {
	f := newFakeCups(t)
	exit := mustStart(t, "", false, fastConfig())
	packed := packRooms(exit.RoomUUIDs())
	f.locked(func() { f.failJoins = true })
	if _, err := startPeer(t, packed, true, fastConfig()); err == nil {
		t.Fatal("client with no room to enter must not report success")
	}
}

func TestBatchesStayUnderCursorLimit(t *testing.T) {
	f := newFakeCups(t)
	cfg := fastConfig()
	exit, client := startPair(t, cfg)

	body := bytes.Repeat([]byte{0xab}, 7000)
	var want [][]byte
	for i := 0; i < 200; i++ {
		p := append([]byte{byte(i)}, body...)
		want = append(want, p)
		if err := client.Send(p); err != nil {
			t.Fatal(err)
		}
	}
	expectSet(t, exit, want)
	f.locked(func() {
		if f.maxCursors > cfg.MaxCursors {
			t.Fatalf("%d cursors in one message, limit %d", f.maxCursors, cfg.MaxCursors)
		}
	})
	if err := client.Send(make([]byte, cfg.MaxPayloadBytes+1)); err == nil {
		t.Fatal("a payload that can't fit in one message must be refused, not sent")
	}
}

// A packet larger than one message must be split on send and stitched back
// on receive, in order and intact. This is the throughput path that broke
// against the real server when a whole batch went in one oversized message.
func TestLargePacketsSplitAndReassemble(t *testing.T) {
	f := newFakeCups(t)
	cfg := fastConfig()
	exit, client := startPair(t, cfg)

	// Each packet spans several messages; distinct contents so a swap shows.
	const n = 40
	sizes := []int{cfg.MaxMessageData - 5, cfg.MaxMessageData, cfg.MaxMessageData + 5, 3*cfg.MaxMessageData + 1, 8192}
	want := make([][]byte, n)
	for i := 0; i < n; i++ {
		size := sizes[i%len(sizes)]
		p := make([]byte, size)
		for j := range p {
			p[j] = byte(i*31 + j)
		}
		want[i] = p
		if err := client.Send(p); err != nil {
			t.Fatalf("packet %d (%d bytes): %v", i, size, err)
		}
	}
	// Each packet reassembles within whichever room carried it; across rooms
	// they may arrive in a different order, so check the set, not the order.
	expectSet(t, exit, want)
	f.locked(func() {
		if f.maxCursors > cfg.MaxCursors {
			t.Fatalf("%d cursors in one message, over the %d limit", f.maxCursors, cfg.MaxCursors)
		}
	})
}

func TestNumberPackingRoundTrips(t *testing.T) {
	for _, n := range []int{0, 1, 2, 5, 6, 7, 11, 12, 13, 100, 4096} {
		in := make([]byte, n)
		for i := range in {
			in[i] = byte(i*7 + 1) // never all-zero, so nothing looks like padding
		}
		out := bytesFromNumbers(packNumbers(in))
		if len(out) < len(in) || !bytes.Equal(out[:len(in)], in) {
			t.Fatalf("len %d did not round-trip", n)
		}
		// padding is only trailing zeros
		for _, b := range out[len(in):] {
			if b != 0 {
				t.Fatalf("len %d: non-zero padding", n)
			}
		}
	}
	// values must stay inside what cups keeps exact (< 2^53).
	for _, v := range packNumbers(bytes.Repeat([]byte{0xff}, 4096)) {
		if v >= 1<<(8*bytesPerNumber) {
			t.Fatalf("number %d exceeds %d bytes", v, bytesPerNumber)
		}
	}
}

// Centrifugo may pack several messages into one frame; parsing it whole
// used to lose every packet in it.
func TestPackedFramesAreTakenApart(t *testing.T) {
	f := newFakeCups(t)
	f.pack = true
	exit, client := startPair(t, fastConfig())
	deliver(t, client, exit, []byte("up"), 2*time.Second)
	deliver(t, exit, client, []byte("down"), 2*time.Second)
}

func TestStopHangsUpRightAway(t *testing.T) {
	f := newFakeCups(t)
	_, client := startPair(t, fastConfig())
	before := f.openConns()

	client.Stop()
	waitFor(t, time.Second, "client sockets closed", func() bool {
		return f.openConns() == before-len(client.wss)
	})
	if client.IsConnected() {
		t.Fatal("stopped transport says connected")
	}
	if err := client.Send([]byte("x")); err == nil {
		t.Fatal("send after stop must fail")
	}
	client.Stop() // twice must be harmless
}

func TestStopDuringStartAbortsIt(t *testing.T) {
	f := newFakeCups(t)
	exit := mustStart(t, "", false, fastConfig())
	packed := packRooms(exit.RoomUUIDs())

	stall := make(chan struct{})
	defer close(stall)
	f.locked(func() { f.stall = stall })

	tr := NewCupsonlineTransport(packed, transport.DefaultConfig(), true)
	tr.config = fastConfig()
	done := make(chan error, 1)
	go func() { done <- tr.Start() }()
	time.Sleep(100 * time.Millisecond)
	tr.Stop()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Start after Stop must not report success")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stop didn't cut Start short")
	}
}

// gorilla allocates the socket buffers whole for every connection: at the
// old 32 MB each, four rooms took 256 MB on the phone, again on every
// reconnect.
func TestChannelsDontHoardMemory(t *testing.T) {
	newFakeCups(t)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	exit, client := startPair(t, fastConfig())
	runtime.ReadMemStats(&after)
	conns := len(exit.wss) + len(client.wss)
	if grew := int64(after.HeapAlloc) - int64(before.HeapAlloc); grew > 64<<20 {
		t.Fatalf("%d channels took %d MB of heap", conns, grew>>20)
	}
}

func TestPickRoomSpreadsAndSkipsDown(t *testing.T) {
	tr := &CupsonlineTransport{}
	for i := 0; i < 3; i++ {
		ws := &cupsWS{idx: i, roomUUID: fmt.Sprintf("room-%d-0000", i)}
		ws.connected.Store(true)
		tr.wss = append(tr.wss, ws)
	}

	// Round-robin visits every connected room.
	seen := map[*cupsWS]bool{}
	for i := 0; i < 30; i++ {
		seen[tr.pickRoom()] = true
	}
	if len(seen) != 3 {
		t.Fatalf("round-robin used %d of 3 rooms", len(seen))
	}

	// A disconnected room is skipped.
	tr.wss[1].connected.Store(false)
	for i := 0; i < 30; i++ {
		if tr.pickRoom() == tr.wss[1] {
			t.Fatal("pickRoom returned a disconnected room")
		}
	}

	// None up -> nil.
	for _, ws := range tr.wss {
		ws.connected.Store(false)
	}
	if tr.pickRoom() != nil {
		t.Fatal("no room up: pickRoom must return nil")
	}
}

// Rooms the wizard creates from the app are the exit's from its first start:
// it joins them instead of making its own, and a client with the same list
// reaches it.
func TestCreateRoomListIsWhatTheExitJoins(t *testing.T) {
	f := newFakeCups(t)
	list, err := CreateRoomList(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ids, err := unpackRooms(list)
	if err != nil || len(ids) != DefaultCupsonlineConfig().NumRooms {
		t.Fatalf("room list %q: %v %v", list, ids, err)
	}
	created := f.roomsCreated()

	cfg := fastConfig()
	exit := mustStart(t, list, false, cfg)
	client := mustStart(t, list, true, cfg)
	waitFor(t, 5*time.Second, "all channels up", func() bool {
		return allConnected(exit) && allConnected(client)
	})
	if n := f.roomsCreated() - created; n != 0 {
		t.Fatalf("the exit made %d rooms of its own", n)
	}
	if got := exit.RoomList(); got != list {
		t.Fatalf("exit room list %q, want %q", got, list)
	}
	deliver(t, client, exit, []byte("up"), 2*time.Second)
	deliver(t, exit, client, []byte("down"), 2*time.Second)
}

// cups.online turning an address away must reach the wizard as that, not
// as a stopped transport.
func TestCreateRoomListReportsRefusal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) }))
	defer srv.Close()
	old := baseRoomURL
	baseRoomURL = srv.URL + "/live-coding/"
	defer func() { baseRoomURL = old }()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := CreateRoomList(ctx)
	if err == nil || !strings.Contains(err.Error(), "ограничение") {
		t.Fatalf("got %v", err)
	}
}
