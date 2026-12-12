package cupsonline

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/netbind"
	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

// baseRoomURL is where the rooms live. It's a variable only so tests can aim
// the transport at a local stand-in for cups.online.
var baseRoomURL = "https://interview.cups.online/live-coding/"

// SetBaseRoomURL aims the transport at another server and returns what puts
// the old address back. For tests only (a fake cups.online, in this package's
// tests and in the native-vs-JS interop tests of transport/script).
func SetBaseRoomURL(u string) (restore func()) {
	old := baseRoomURL
	baseRoomURL = u
	return func() { baseRoomURL = old }
}

const cupsUA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36"

type CupsonlineConfig struct {
	WSHandshakeTimeout  time.Duration
	WSReadTimeout       time.Duration
	WSWriteTimeout      time.Duration
	KeepAliveInterval   time.Duration
	ReconnectMinDelay   time.Duration
	ReconnectMaxDelay   time.Duration
	ReconnectMultiplier float64
	HTTPTimeout         time.Duration

	// Комнату, похожую на закрытую, проверяем не чаще этого: от Min с
	// удвоением до Max. Каждая такая проверка может заставить cups выдать
	// новую комнату, так что долбить её нельзя.
	RoomGoneRetryMin time.Duration
	RoomGoneRetryMax time.Duration

	// Батчинг внутри одного WS. Данные едут в целых row/column курсоров
	// (bytesPerNumber байт на число, два числа на курсор): cups.online больше
	// не принимает строку в column, но массив целых курсоров ретранслирует
	// как есть, дословно и по порядку.
	//
	// BatchMaxBytes — сколько байт пакетов копится за одну отправку.
	// MaxMessageData — сколько байт едет в одном сообщении: на проводе число
	// стоит ~4× своих байт, поэтому пачка режется на несколько сообщений,
	// каждое заведомо под потолком сервера (проверено probe'ом: ~21 KB
	// проходит, ~44 KB уже нет), а приёмная сторона склеивает их по порядку.
	// MaxCursors — страховочный потолок массива в одном сообщении.
	BatchMaxPackets int
	BatchMaxBytes   int
	MaxMessageData  int
	MaxCursors      int
	BatchTimeout    time.Duration

	// SendInterval is the least time between two messages on one channel: a
	// floor against micro-bursts, not the main throttle. On the striped wire
	// the pace is set by SendWindow (ack feedback), so this only keeps two
	// messages from leaving the same instant.
	SendInterval time.Duration
	// StreamResyncAfter gives up a packet whose rest has not come for this
	// long: a message of the sender's batch was lost, and the stream would
	// stay out of sync. 0 waits forever.
	StreamResyncAfter time.Duration

	// SendWindow is how many cursor RPCs a striped lane keeps in flight
	// before it waits for a reply. cups.online relays a room only so fast
	// (benchmarked ~130-200 KB/s delivered per room, the shard decides);
	// firing faster than that is dropped silently from the relay fan-out, so
	// a lane with no feedback wastes most of what it sends (measured 71% loss
	// at the old 12 ms cadence) and the stripe then spends retransmissions on
	// the drops and stalls the tunnel's TCP head-of-line. Bounding the RPCs in
	// flight makes a slow room (or a slow uplink) push back instead: the lane
	// sends again only once the server has answered, so it self-paces to each
	// room's true rate with no relay loss. 3 was the knee in the live sweep
	// (2 underran, 4 began to overrun); 0 turns the gate off.
	SendWindow int

	SendQueueSize int

	// Буферы сокета, а не лимит на сообщение: gorilla выделяет их целиком на
	// каждое соединение. MaxMessageBytes — сколько может прийти одним фреймом.
	ReadBufferSize  int
	WriteBufferSize int
	MaxMessageBytes int

	MaxPayloadBytes int

	NumRooms        int
	RoomCreatePause time.Duration

	// RPCInterval is the least gap between two cursor calls of one room on
	// the striped wire, and AckInterval how oftener than never the receiver
	// acks (each ack is a call on one of its rooms). 0: rpcInterval and
	// ackInterval. Tests shorten both against the in-process fake.
	RPCInterval time.Duration
	AckInterval time.Duration
	// RPCRate is how many requests a second all the rooms of one node send
	// together: the server counts the requests of an address (see
	// rpcBudget). 0: the default; negative: unlimited (tests).
	RPCRate float64

	StatsInterval time.Duration
	// Network the rooms' sockets dial through (TransportConfig.Network).
	Network string
}

func DefaultCupsonlineConfig() CupsonlineConfig {
	return CupsonlineConfig{
		WSHandshakeTimeout: 15 * time.Second,
		// Сервер пингует каждые ~25 с и отвечает на наш keepalive раз в 20 с,
		// так что полторы минуты тишины — это мёртвое соединение.
		WSReadTimeout:       90 * time.Second,
		WSWriteTimeout:      15 * time.Second,
		KeepAliveInterval:   20 * time.Second,
		ReconnectMinDelay:   100 * time.Millisecond,
		ReconnectMaxDelay:   10 * time.Second,
		ReconnectMultiplier: 1.3,
		HTTPTimeout:         30 * time.Second,

		RoomGoneRetryMin: time.Minute,
		RoomGoneRetryMax: 30 * time.Minute,

		BatchMaxPackets: 256,
		BatchMaxBytes:   22000,
		// 12288 bytes of data → ~2050 cursor integers → ~38 KB on the wire;
		// the live relay bench delivers 0% loss up to here, ~200 KB/s per
		// room (vs 134 at 8192), while 16000 trips the server's 1009
		// "message too big". The far side reassembles by the length prefix,
		// so a peer that still chunks at 8192 interops.
		MaxMessageData: 12288,
		// 12288 data bytes pack into ~1025 cursor integers; the live server
		// takes well over 2000 in one message, so this headroom is safe.
		MaxCursors:   1100,
		BatchTimeout: 2 * time.Millisecond,
		SendInterval: 12 * time.Millisecond,
		SendWindow:   3,
		RPCInterval:  rpcInterval,
		AckInterval:  ackInterval,
		RPCRate:      rpcRateSetting(),
		// The old (unstriped) wire: a batch arrives as a burst of messages
		// SendInterval apart, well under a second even for the largest packet.
		StreamResyncAfter: 2 * time.Second,

		// В очереди кадры кодека (до ~8 KB), а не IP-пакеты: очередь длиннее
		// — это уже не буфер, а секунды задержки.
		SendQueueSize: 1024,

		ReadBufferSize:  64 << 10,
		WriteBufferSize: 64 << 10,
		MaxMessageBytes: 8 << 20,

		// Длина пакета во внутреннем кадре — uint16, так что один пакет не
		// может быть больше 65535 байт. Кадр кодека (до ~8 KB) с запасом
		// помещается и режется на сообщения при отправке.
		MaxPayloadBytes: 65535,

		NumRooms:        8,
		RoomCreatePause: 500 * time.Millisecond,

		StatsInterval: 5 * time.Second,
	}
}

var (
	reMetaConnToken = regexp.MustCompile(`<meta[^>]+name="centrifuge-connection-token"[^>]+content="([^"]+)"`)
	reMetaConnURL   = regexp.MustCompile(`<meta[^>]+name="centrifuge-connection-url"[^>]+content="([^"]+)"`)
	reMetaSubURL    = regexp.MustCompile(`<meta[^>]+name="centrifuge-subscription-token-url"[^>]+content="([^"]+)"`)
	reDataRoomUUID  = regexp.MustCompile(`data-room="\{&quot;uuid&quot;:\s*&quot;([0-9a-f-]{36})&quot;`)
	reDataUserUUID  = regexp.MustCompile(`data-user="\{&quot;uuid&quot;:\s*&quot;([0-9a-f-]{36})&quot;`)
)

type cupsAuth struct {
	roomUUID   string
	userUUID   string
	connToken  string
	connURL    string
	subURL     string
	subToken   string
	channel    string
	httpClient *http.Client
	csrfToken  string
}

// authorize loads a room page and collects what it takes to join the room's
// channel. session carries the cookies of an earlier join over (nil starts a
// fresh one), so re-joining doesn't add a new participant every time.
func authorize(ctx context.Context, roomURL string, session *http.Client) (*cupsAuth, error) {
	client := session
	if client == nil {
		jar, _ := cookiejar.New(nil)
		client = &http.Client{
			Jar:     jar,
			Timeout: 30 * time.Second,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 5 {
					return fmt.Errorf("too many redirects")
				}
				return nil
			},
		}
	}

	req, _ := http.NewRequestWithContext(ctx, "GET", roomURL, nil)
	req.Header.Set("User-Agent", cupsUA)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	req.Header.Set("Accept-Language", "ru-RU,ru;q=0.9")

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("GET room: %w", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
		return nil, fmt.Errorf("%w: GET room status %d", errRoomGone, resp.StatusCode)
	}
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("GET room status %d", resp.StatusCode)
	}

	html := string(body)
	a := &cupsAuth{
		roomUUID:   firstMatch(reDataRoomUUID, html),
		userUUID:   firstMatch(reDataUserUUID, html),
		connToken:  firstMatch(reMetaConnToken, html),
		connURL:    firstMatch(reMetaConnURL, html),
		subURL:     firstMatch(reMetaSubURL, html),
		httpClient: client,
	}
	for _, c := range client.Jar.Cookies(mustParseURL(roomURL)) {
		if c.Name == "csrftoken" {
			a.csrfToken = c.Value
			break
		}
	}
	if a.roomUUID == "" || a.userUUID == "" {
		// A closed room's page renders without the room/user data.
		return nil, fmt.Errorf("%w: room/user uuid missing", errRoomGone)
	}
	if a.connToken == "" || a.connURL == "" || a.subURL == "" {
		return nil, fmt.Errorf("centrifuge meta missing")
	}
	if a.csrfToken == "" {
		return nil, fmt.Errorf("csrftoken missing")
	}
	a.channel = fmt.Sprintf("$shared_editor:room-%s", a.roomUUID)

	subBody, _ := json.Marshal(map[string]string{"channel": a.channel})
	req2, _ := http.NewRequestWithContext(ctx, "POST", a.subURL, bytes.NewReader(subBody))
	req2.Header.Set("User-Agent", cupsUA)
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-CSRFToken", a.csrfToken)
	req2.Header.Set("Origin", originOf(roomURL))
	req2.Header.Set("Referer", roomURL)

	resp2, err := client.Do(req2)
	if err != nil {
		return nil, fmt.Errorf("POST sub token: %w", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != 200 {
		return nil, fmt.Errorf("sub token status %d", resp2.StatusCode)
	}
	var subResp struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body2, &subResp); err != nil {
		return nil, err
	}
	a.subToken = subResp.Token
	if a.subToken == "" {
		return nil, fmt.Errorf("empty sub token")
	}
	utils.Debugf("[CUPS] auth OK: room=%s user=%s", a.roomUUID, a.userUUID)
	return a, nil
}

var (
	// errRoomGone marks a room that no longer exists, as opposed to a network
	// hiccup on the way to it.
	errRoomGone = errors.New("комната не существует")
	// errRefused marks Centrifugo turning our tokens down, with an error
	// reply or by hanging up mid-handshake. Only a fresh join fixes that.
	errRefused = errors.New("refused")
	errNoRoom  = errors.New("cups: нет подключённой комнаты")
	errStopped = errors.New("cups: транспорт остановлен")
)

func joinURL(roomUUID string) string { return baseRoomURL + "?room=" + roomUUID }

// joinRoom enters an existing room. A room that's gone can come back as a
// fresh one (a different uuid) instead of an error, so that counts as gone.
func joinRoom(ctx context.Context, roomUUID string, session *http.Client) (*cupsAuth, error) {
	a, err := authorize(ctx, joinURL(roomUUID), session)
	if err != nil {
		return nil, err
	}
	if a.roomUUID != roomUUID {
		return nil, fmt.Errorf("%w: вместо неё выдана новая %s", errRoomGone, shortRoom(a.roomUUID))
	}
	return a, nil
}

// readReply waits for the reply to command id. Centrifugo reports refusals
// (expired token, unknown channel...) as {"error": ...} in the reply, which
// used to be ignored - the channel then just sat there never receiving
// anything. Centrifugo may also pack several messages into one frame, one per
// line; whatever else comes along (a ping, a push) goes to other.
func readReply(conn *websocket.Conn, timeout time.Duration, id int, what string, other func([]byte)) error {
	deadline := time.Now().Add(timeout)
	for {
		conn.SetReadDeadline(deadline)
		_, raw, err := conn.ReadMessage()
		if err != nil {
			var closeErr *websocket.CloseError
			if errors.As(err, &closeErr) {
				return fmt.Errorf("%w: %s: %v", errRefused, what, err)
			}
			return err
		}
		found := false
		var refusal error
		for _, line := range splitFrame(raw) {
			if !found {
				if ok, err := matchReply(line, id); ok {
					found, refusal = true, err
					continue
				}
			}
			if other != nil {
				other(line)
			}
		}
		if refusal != nil {
			return fmt.Errorf("%w: %s: %v", errRefused, what, refusal)
		}
		if found {
			return nil
		}
	}
}

// matchReply reports whether line is the reply to command id, and the error
// it carries if it is one.
func matchReply(line []byte, id int) (bool, error) {
	if isPing(line) {
		return false, nil
	}
	var reply struct {
		ID    int `json:"id"`
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(line, &reply) != nil || reply.ID != id {
		return false, nil
	}
	if reply.Error != nil {
		return true, fmt.Errorf("%d %s", reply.Error.Code, reply.Error.Message)
	}
	return true, nil
}

// splitFrame takes apart a frame Centrifugo may have packed several messages
// into, one per line. Parsing such a frame whole fails, which silently lost
// every packet in it.
func splitFrame(raw []byte) [][]byte {
	var out [][]byte
	for _, line := range bytes.Split(raw, []byte{'\n'}) {
		if line = bytes.TrimSpace(line); len(line) > 0 {
			out = append(out, line)
		}
	}
	return out
}

// isPing reports a Centrifugo server ping, which must be answered in kind.
func isPing(line []byte) bool { return string(line) == "{}" }

func shortRoom(roomUUID string) string {
	if len(roomUUID) > 8 {
		return roomUUID[:8]
	}
	return roomUUID
}

// fmtUptime renders a duration the way the log reads best: "47ч12м", "3м05с".
func fmtUptime(d time.Duration) string {
	d = d.Round(time.Second)
	h, m, s := int(d.Hours()), int(d.Minutes())%60, int(d.Seconds())%60
	if h > 0 {
		return fmt.Sprintf("%dч%02dм", h, m)
	}
	return fmt.Sprintf("%dм%02dс", m, s)
}

// parseRoomList pulls room uuids out of --url: the packed base64 list the
// exit node prints, bare or as ?rooms=, or a single ?room=.
func parseRoomList(rawURL string) []string {
	ids, _ := parseRooms(rawURL)
	return ids
}

// parseRooms is parseRoomList plus whether the list is in the striped format
// (transport.PackRooms): a single ?room= (a phpbox exit) never is.
func parseRooms(rawURL string) ([]string, bool) {
	ids, striped, _ := parseRoomsText(rawURL)
	return ids, striped
}

// parseRoomsText is parseRooms plus whether the list is in the third format,
// a stripe whose lanes carry in the rooms' text (transport.PackTextRooms).
func parseRoomsText(rawURL string) (ids []string, striped, text bool) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil, false, false
	}
	if u, err := url.Parse(rawURL); err == nil {
		q := u.Query()
		if packed := q.Get("rooms"); packed != "" {
			if ids, striped, err := transport.UnpackRooms(packed); err == nil {
				return ids, striped, striped && transport.TextRooms(packed)
			}
		} else if single := q.Get("room"); single != "" {
			return []string{single}, false, false
		}
	}
	if ids, striped, err := transport.UnpackRooms(rawURL); err == nil {
		return ids, striped, striped && transport.TextRooms(rawURL)
	}
	return nil, false, false
}

func createRooms(ctx context.Context, baseURL string, n int, pause time.Duration) ([]*cupsAuth, error) {
	if baseURL == "" {
		baseURL = baseRoomURL
	}
	out := make([]*cupsAuth, 0, n)
	delay := pause
	if delay <= 0 {
		delay = 150 * time.Millisecond
	}
	var lastErr error
	for i := 0; i < n; i++ {
		var a *cupsAuth
		for attempt := 0; attempt < 6; attempt++ {
			a, lastErr = authorize(ctx, baseURL, nil)
			if lastErr == nil {
				break
			}
			msg := lastErr.Error()
			var wait time.Duration
			if strings.Contains(msg, "403") || strings.Contains(msg, "429") {
				wait = delay * time.Duration(1<<uint(attempt))
				if wait > 30*time.Second {
					wait = 30 * time.Second
				}
			} else {
				wait = delay * time.Duration(attempt+1)
			}
			utils.Debugf("[CUPS] room %d attempt %d failed: %v (wait %v)", i+1, attempt+1, lastErr, wait)
			if !sleepCtx(ctx, wait) {
				return nil, fmt.Errorf("%w (%v)", errStopped, lastErr)
			}
		}
		if a == nil {
			utils.Debugf("[CUPS] room %d skipped: %v", i+1, lastErr)
			continue
		}
		out = append(out, a)
		utils.Debugf("[CUPS] created room %d/%d: %s", i+1, n, a.roomUUID)
		if i < n-1 && !sleepCtx(ctx, delay) {
			return nil, errStopped
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("could not create any room: %v", lastErr)
	}
	return out, nil
}

// CreateRoomList creates new rooms, as an exit started without a room list
// does, and returns their packed list for --url. The "Своя нода" wizard
// creates them from the app so the node starts with the list in its config
// and keeps the same rooms, and the same link, across restarts.
func CreateRoomList(ctx context.Context) (string, error) {
	cfg := DefaultCupsonlineConfig()
	auths, err := createRooms(ctx, baseRoomURL, cfg.NumRooms, cfg.RoomCreatePause)
	if err != nil {
		if strings.Contains(err.Error(), "403") || strings.Contains(err.Error(), "429") {
			return "", errors.New("cups.online отказывает этому адресу в новых комнатах (похоже на ограничение по частоте), попробуйте позже или выберите другой транспорт")
		}
		return "", err
	}
	ids := make([]string, len(auths))
	for i, a := range auths {
		ids[i] = a.roomUUID
	}
	return transport.PackRooms(ids, stripeNewRooms()), nil
}

// CreateRoom creates one room and returns its uuid: what a phpbox exit, which
// joins exactly one room, needs.
func CreateRoom(ctx context.Context) (string, error) {
	cfg := DefaultCupsonlineConfig()
	auths, err := createRooms(ctx, baseRoomURL, 1, cfg.RoomCreatePause)
	if err != nil {
		if strings.Contains(err.Error(), "403") || strings.Contains(err.Error(), "429") {
			return "", errors.New("cups.online отказывает этому адресу в новых комнатах (похоже на ограничение по частоте), попробуйте позже или выберите другой транспорт")
		}
		return "", err
	}
	if len(auths) == 0 {
		return "", errors.New("cups.online не создал комнату")
	}
	return auths[0].roomUUID, nil
}

// packRooms packs a list in the old, unstriped format.
func packRooms(ids []string) string { return transport.PackRooms(ids, false) }

func unpackRooms(s string) ([]string, error) {
	ids, _, err := transport.UnpackRooms(s)
	return ids, err
}

func envInt(name string) int {
	n, _ := strconv.Atoi(os.Getenv(name))
	return n
}

// stripeNewRooms: rooms an exit or the wizard creates now get the striped
// list, unless CUPS_STRIPE=0 asks for the old wire (for peers older than
// 0.7.1).
func stripeNewRooms() bool { return os.Getenv("CUPS_STRIPE") != "0" }

// sleepCtx waits for d, or less if ctx ends first; it reports whether the
// whole wait went by.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// ---- per-channel stats ----

type channelStats struct {
	idx         int
	roomUUID    string
	packetsSent atomic.Uint64
	packetsRecv atomic.Uint64
	bytesSent   atomic.Uint64
	bytesRecv   atomic.Uint64
	batchesSent atomic.Uint64
	batchesRecv atomic.Uint64
	reconnects  atomic.Uint64
	dropped     atomic.Uint64
	rpcErrors   atomic.Uint64 // the server turned a message down
}

// ---- WS ----

type cupsWS struct {
	idx      int
	roomUUID string
	joinedAt time.Time

	// authPtr is swapped on every re-join (fresh tokens), so it's atomic. It
	// stays nil until the room has been entered at least once.
	authPtr atomic.Pointer[cupsAuth]
	// session keeps the cookies between joins (run's goroutine only).
	session *http.Client

	// dead is set while the room looks closed; onRoomState reports the
	// change so the operator can see when (and after how long) it happened.
	dead        atomic.Bool
	goneDelay   time.Duration // run's goroutine only
	lastSend    time.Time     // sendLoop goroutine only; paces messages
	onRoomState func()

	config CupsonlineConfig
	conn   *websocket.Conn

	writeMu sync.Mutex
	rpcID   atomic.Int64
	onData  func([]byte)

	ctx       context.Context
	connected atomic.Bool

	// recvBufs reassemble each peer's byte stream across messages (one packet
	// may be split over several), one buffer per room member: when two members
	// send at once - two generations of a PHP exit handing over - a packet cut
	// across messages must not take the other member's bytes into its middle.
	// Touched only by the read goroutine, and reset on every reconnect - a
	// packet split across a drop is lost, like on any link.
	recvBufs map[string][]byte
	// recvSince is when each member's pending part of a packet began.
	recvSince map[string]time.Time

	sendQueue chan []byte

	// pull, when set, makes this room a stripe lane: sendLoop takes pieces
	// from the stripe instead of sendQueue (see pullLoop). wake says the
	// stripe has something for it, or that an in-flight RPC was answered.
	pull atomic.Pointer[func(max int) [][]byte]
	wake chan struct{}
	// inflight counts cursor RPCs sent on this socket and not yet answered;
	// dataIDs are their command ids. The puller waits while inflight reaches
	// the window (see pullLoop); a reply decrements it (see handleReply).
	// Both are reset with the socket.
	window   int
	inflight atomic.Int64
	dataIDs  sync.Map
	// framed: on the striped wire every message carries whole packets only
	// (see pullLoop), so it is read on its own, without a stream buffer.
	framed bool
	// budget is the requests this node may still make, shared by its rooms;
	// nil: unlimited.
	budget *rpcBudget

	// code: the room carries transport in its text, not in cursors (see
	// code.go); writer: this node is the one that writes it. codeSeq is the
	// number in the last text this node wrote, so it knows its own echoes.
	// codeLast and codeKnown are the room's text as the writer last left it
	// (writer goroutine only); codeWait is the calls waiting for a reply.
	code, writer bool
	codeSeq      atomic.Uint32
	codeMu       sync.Mutex
	codeWait     map[int64]chan codeAnswer
	codeLast     string
	codeKnown    bool
	// codeHead is the first part of a piece cut across two messages, waiting
	// for the rest, whose number is codePartID (the reader goroutine only).
	codeHead   []byte
	codePartID uint16

	stats *channelStats
}

func (w *cupsWS) nextID() int64 { return w.rpcID.Add(1) }

func (w *cupsWS) auth() *cupsAuth { return w.authPtr.Load() }

func (w *cupsWS) writeRaw(data []byte) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.conn == nil {
		return fmt.Errorf("ws not connected")
	}
	w.conn.SetWriteDeadline(time.Now().Add(w.config.WSWriteTimeout))
	if err := w.conn.WriteMessage(websocket.TextMessage, data); err != nil {
		// A failed or timed-out write leaves the socket unusable. Closing it
		// makes the reader notice and reconnect instead of sitting on a dead
		// channel until the read timeout.
		w.conn.Close()
		return err
	}
	return nil
}

func (w *cupsWS) writeJSON(v interface{}) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return w.writeRaw(data)
}

// currentConn returns the currently active WebSocket, if any.
func (w *cupsWS) currentConn() *websocket.Conn {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	return w.conn
}

// roomDeadAfterFails is how many joins in a row may fail to reach a
// subscribed channel (with fresh tokens each time) before the room is
// reported closed even though its page still loads.
const roomDeadAfterFails = 5

func (w *cupsWS) run() {
	delay := w.config.ReconnectMinDelay
	fails := 0
	// Start hands over freshly joined rooms; one it couldn't enter has no
	// tokens yet and has to be joined first.
	needJoin := w.auth() == nil
	for w.ctx.Err() == nil {
		if needJoin || w.dead.Load() {
			if err := w.join(); err != nil {
				if !sleepCtx(w.ctx, w.retryDelay(delay)) {
					return
				}
				delay = w.backoff(delay)
				continue
			}
			needJoin = false
		}

		err := w.connectAndServe()
		wasReady := w.connected.Swap(false)
		if w.ctx.Err() != nil {
			return
		}
		utils.Debugf("[CUPS] ws error (%s): %v", w.roomUUID, err)
		if wasReady {
			delay = w.config.ReconnectMinDelay
			fails = 0
		} else if fails++; fails == roomDeadAfterFails {
			w.markDead(fmt.Errorf("канал не поднимается %d раз подряд: %v", fails, err))
		}
		w.stats.reconnects.Add(1)
		// Tokens come from the room page once per join and can expire, so
		// reconnecting with the old ones may never work again. Re-join when
		// Centrifugo turned them down, and every other failed attempt in case
		// it said so just by hanging up. A connection that was working and
		// dropped just reconnects: a join is two page loads, and a reconnect
		// storm of those is how an IP gets rate-limited.
		needJoin = errors.Is(err, errRefused) || (!wasReady && fails%2 == 0)
		if !sleepCtx(w.ctx, w.retryDelay(delay)) {
			return
		}
		delay = w.backoff(delay)
	}
}

// retryDelay is the wait before the next attempt: the usual backoff, or the
// much slower probe interval while the room looks closed.
func (w *cupsWS) retryDelay(delay time.Duration) time.Duration {
	if !w.dead.Load() {
		return delay
	}
	d := w.goneDelay
	w.goneDelay = min(2*d, w.config.RoomGoneRetryMax)
	return d
}

func (w *cupsWS) backoff(delay time.Duration) time.Duration {
	return min(time.Duration(float64(delay)*w.config.ReconnectMultiplier), w.config.ReconnectMaxDelay)
}

// join enters the room for fresh tokens, in the same session as before. This
// is also where a closed room shows itself.
func (w *cupsWS) join() error {
	a, err := joinRoom(w.ctx, w.roomUUID, w.session)
	if err != nil {
		// Next time from a clean session, in case this one is what's broken.
		w.session = nil
		if errors.Is(err, errRoomGone) {
			w.markDead(err)
		} else if w.ctx.Err() == nil {
			utils.Debugf("[CUPS] join %s failed: %v", w.roomUUID, err)
		}
		return err
	}
	w.session = a.httpClient
	w.authPtr.Store(a)
	return nil
}

func (w *cupsWS) markDead(err error) {
	if w.dead.Swap(true) {
		return
	}
	utils.Infof("[ERROR] Cups: комната %s закрылась (в работе %s): %v",
		shortRoom(w.roomUUID), fmtUptime(time.Since(w.joinedAt)), err)
	if w.onRoomState != nil {
		w.onRoomState()
	}
}

func (w *cupsWS) markAlive() {
	w.goneDelay = w.config.RoomGoneRetryMin
	if !w.dead.Swap(false) {
		return
	}
	utils.Infof("[CUPS] Cups: комната %s снова доступна", shortRoom(w.roomUUID))
	if w.onRoomState != nil {
		w.onRoomState()
	}
}

func (w *cupsWS) connectAndServe() error {
	a := w.auth()
	wsURL := strings.Replace(a.connURL, "https://", "wss://", 1)
	wsURL = strings.Replace(wsURL, "http://", "ws://", 1)
	wsURL = strings.TrimRight(wsURL, "/") + "/websocket"

	header := http.Header{}
	header.Set("Origin", originOf(a.connURL))
	header.Set("User-Agent", cupsUA)
	for _, c := range a.httpClient.Jar.Cookies(mustParseURL(a.connURL)) {
		header.Add("Cookie", c.Name+"="+c.Value)
	}

	dial := netbind.DialContextFor(w.config.Network)
	if w.framed {
		dial = dialLane(dial)
	}
	dialer := websocket.Dialer{
		NetDialContext:   dial,
		HandshakeTimeout: w.config.WSHandshakeTimeout,
		ReadBufferSize:   w.config.ReadBufferSize,
		WriteBufferSize:  w.config.WriteBufferSize,
	}
	conn, _, err := dialer.DialContext(w.ctx, wsURL, header)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	// Stop mustn't have to wait for the server's next message to take the
	// reader down.
	unhook := context.AfterFunc(w.ctx, func() { conn.Close() })
	defer unhook()
	w.writeMu.Lock()
	w.conn = conn
	w.writeMu.Unlock()
	defer func() {
		w.writeMu.Lock()
		w.conn = nil
		w.writeMu.Unlock()
		conn.Close()
	}()

	conn.SetReadLimit(int64(w.config.MaxMessageBytes))
	// Fresh socket, fresh stream: drop any half-assembled packet from before.
	w.recvBufs = nil
	w.recvSince = nil
	// The replies to RPCs sent on the old socket will never come; start the
	// in-flight count and its ids clean so the puller isn't stuck at the
	// window forever.
	w.inflight.Store(0)
	w.dataIDs.Range(func(k, _ any) bool { w.dataIDs.Delete(k); return true })
	if w.code {
		w.failCodeCalls(errNoSocket)
	}

	if err := w.writeJSON(map[string]interface{}{
		"id": 1, "connect": map[string]interface{}{"token": a.connToken, "name": "js"},
	}); err != nil {
		return err
	}
	if err := readReply(conn, w.config.WSHandshakeTimeout, 1, "connect", w.handleReply); err != nil {
		return err
	}
	if err := w.writeJSON(map[string]interface{}{
		"id": 2, "subscribe": map[string]interface{}{"channel": a.channel, "token": a.subToken},
	}); err != nil {
		return err
	}
	if err := readReply(conn, w.config.WSHandshakeTimeout, 2, "subscribe", w.handleReply); err != nil {
		return err
	}
	w.connected.Store(true)
	w.markAlive()
	select {
	case w.wake <- struct{}{}:
	default:
	}
	utils.Debugf("[CUPS] WS ready: %s", a.roomUUID)

	kaStop := make(chan struct{})
	go w.keepAliveLoop(kaStop)
	defer close(kaStop)

	for {
		conn.SetReadDeadline(time.Now().Add(w.config.WSReadTimeout))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		w.handleMessage(raw)
	}
}

func (w *cupsWS) keepAliveLoop(stop chan struct{}) {
	t := time.NewTicker(w.config.KeepAliveInterval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-w.ctx.Done():
			return
		case <-t.C:
			// A request like any other: it counts the same on the server.
			if w.budget != nil && !w.budget.wait(w.ctx) {
				return
			}
			_ = w.writeJSON(map[string]interface{}{
				"rpc": map[string]interface{}{
					"method": "shared_editor_ping",
					"data":   map[string]interface{}{"room": w.auth().roomUUID, "user": w.auth().userUUID},
				},
				"id": w.nextID(),
			})
		}
	}
}

func (w *cupsWS) sendLoop() {
	if w.writer {
		if src := w.pull.Load(); src != nil {
			w.codeLoop(*src)
		}
		return
	}
	if src := w.pull.Load(); src != nil {
		w.pullLoop(*src)
		return
	}
	batch := make([][]byte, 0, w.config.BatchMaxPackets)
	totalBytes := 0
	timer := time.NewTimer(w.config.BatchTimeout)
	timer.Stop()
	defer timer.Stop()

	flush := func() {
		timer.Stop()
		if len(batch) == 0 {
			return
		}
		if !w.connected.Load() {
			// The channel went down with this batch still here. New traffic
			// has already moved to a room that's up, and by the time this one
			// is back the batch is stale, so it's dropped rather than
			// delivered late and out of order.
			w.stats.dropped.Add(uint64(len(batch)))
		} else if err := w.sendBatch(batch); err != nil {
			w.stats.dropped.Add(uint64(len(batch)))
			utils.Debugf("[CUPS] batch send (%s): %v", w.roomUUID, err)
		}
		clear(batch)
		batch = batch[:0]
		totalBytes = 0
	}

	for {
		select {
		case <-w.ctx.Done():
			return
		case pkt := <-w.sendQueue:
			// Flush before a packet that would overflow the batch, not after
			// it: otherwise a batch ends up a whole packet over the limit.
			if len(batch) > 0 && totalBytes+2+len(pkt) > w.config.BatchMaxBytes {
				flush()
			}
			batch = append(batch, pkt)
			totalBytes += 2 + len(pkt)
			if len(batch) >= w.config.BatchMaxPackets || totalBytes >= w.config.BatchMaxBytes {
				flush()
			} else if len(batch) == 1 {
				timer.Reset(w.config.BatchTimeout)
			}
		case <-timer.C:
			flush()
		}
	}
}

func (w *cupsWS) sendBatch(batch [][]byte) error {
	var buf bytes.Buffer
	var hdr [2]byte
	totalRaw := 0
	for _, p := range batch {
		binary.BigEndian.PutUint16(hdr[:], uint16(len(p)))
		buf.Write(hdr[:])
		buf.Write(p)
		totalRaw += len(p)
	}
	blob := buf.Bytes()

	// One message can only carry so much before the server drops it, so a
	// batch is cut into chunks and each goes as its own message. The far side
	// stitches them back together in order.
	for off := 0; off < len(blob); off += w.config.MaxMessageData {
		end := min(off+w.config.MaxMessageData, len(blob))
		if err := w.pace(); err != nil {
			return err
		}
		if err := w.sendChunk(blob[off:end]); err != nil {
			return err
		}
	}
	w.stats.packetsSent.Add(uint64(len(batch)))
	w.stats.bytesSent.Add(uint64(totalRaw))
	w.stats.batchesSent.Add(1)
	return nil
}

// cupsNow is the receive clock; tests move it.
var cupsNow = time.Now

// pullLoop is sendLoop for a stripe lane. Right before each message may leave
// (SendInterval after the last one) it takes from the stripe as many pieces
// as fit in one message, so what the room cannot carry yet waits in the
// stripe's queue, where CoDel sees it, and a piece's send time is when it
// really leaves - the stripe's loss detection and round trip go by it.
//
// Every message carries whole pieces only ([len u16][piece]...): the server
// may turn a message down or lose it when a room sends near its limit, and a
// piece cut across two messages would then throw the far side's reading of
// the rest of the stream out of step. This way a lost message costs exactly
// its pieces, which the stripe resends. A piece is at most one message
// (stripePieceBytes), so the one that does not fit opens the next message.
func (w *cupsWS) pullLoop(src func(max int) [][]byte) {
	var hdr [2]byte
	var next []byte // a pulled piece that did not fit the last message
	limit := w.config.MaxMessageData
	buf := make([]byte, 0, limit)
	idle := time.NewTimer(time.Hour)
	defer idle.Stop()
	add := func(p []byte) bool {
		if len(buf)+2+len(p) > limit {
			return false
		}
		binary.BigEndian.PutUint16(hdr[:], uint16(len(p)))
		buf = append(buf, hdr[:]...)
		buf = append(buf, p...)
		w.stats.packetsSent.Add(1)
		w.stats.bytesSent.Add(uint64(len(p)))
		return true
	}
	for w.ctx.Err() == nil {
		if !w.connected.Load() {
			if !sleepCtx(w.ctx, 50*time.Millisecond) {
				return
			}
			continue
		}
		// Ack gate: wait while this room already has its window of RPCs
		// unanswered, so a slow room (or uplink) holds the data in the
		// stripe's queue instead of flooding the server with messages it
		// drops from the relay. A reply (or the stripe) sends to wake.
		for w.window > 0 && w.inflight.Load() >= int64(w.window) && w.connected.Load() {
			idle.Reset(lanePollIdle)
			select {
			case <-w.ctx.Done():
				return
			case <-w.wake:
			case <-idle.C:
			}
			idle.Stop()
		}
		if !w.connected.Load() {
			continue
		}
		if w.budget != nil && !w.budget.wait(w.ctx) {
			return
		}
		// A room sends no faster than the server relays (RPCInterval), not
		// SendInterval: the server takes a fast room's calls and drops half
		// of them from the relay without a word.
		interval := w.config.RPCInterval
		if interval <= 0 {
			interval = rpcInterval
		}
		if d := interval - time.Since(w.lastSend); d > 0 {
			if !sleepCtx(w.ctx, d) {
				return
			}
		}
		// The call's payload is this plus the length in front of every
		// piece: together no more than the server relays whole.
		limit = stripeMessageBytes - 2
		buf = buf[:0]
		if next != nil && add(next) {
			next = nil
		}
		for next == nil {
			pieces := src(1)
			if len(pieces) == 0 {
				break
			}
			for _, p := range pieces {
				if next != nil || !add(p) {
					next = p
				}
			}
		}
		if len(buf) == 0 {
			if next != nil {
				// Bigger than a message: the stripe never cuts one so big.
				w.stats.dropped.Add(1)
				next = nil
				continue
			}
			idle.Reset(lanePollIdle)
			select {
			case <-w.ctx.Done():
				return
			case <-w.wake:
			case <-idle.C:
			}
			idle.Stop()
			continue
		}
		w.lastSend = time.Now()
		id := w.nextID()
		w.dataIDs.Store(id, struct{}{})
		w.inflight.Add(1)
		if err := w.sendChunkID(buf, id); err != nil {
			w.dataIDs.Delete(id)
			w.inflight.Add(-1)
			w.stats.dropped.Add(1)
			utils.Debugf("[CUPS] lane send (%s): %v", w.roomUUID, err)
			continue
		}
		w.stats.batchesSent.Add(1)
	}
}

// laneSendBuffer caps the kernel's send buffer on a stripe lane's socket, to
// about two messages (a full one is ~25 KB of cursor JSON). The server takes
// a room's messages only so fast; with the default buffer hundreds of KB sat
// in the socket, the stripe saw round trips of seconds, resent on timeout
// what was only queued, and the resends queued too. Small, the write blocks
// instead, the lane's clock slows to what the server takes, and the backlog
// stays in the stripe's queue where CoDel manages it.
const laneSendBuffer = 64 << 10

// dialLane is dial with laneSendBuffer on the socket.
func dialLane(dial func(ctx context.Context, network, addr string) (net.Conn, error)) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetWriteBuffer(laneSendBuffer)
		}
		return c, nil
	}
}

// lanePollIdle is how long an idle stripe lane sleeps before it asks the
// stripe again without being woken (acks and resends wake it too).
const lanePollIdle = 50 * time.Millisecond

// pace waits out the rest of SendInterval since the last message, so the
// channel never floods the server. Returns errStopped if the transport is
// stopped while waiting.
func (w *cupsWS) pace() error {
	if w.config.SendInterval <= 0 {
		return nil
	}
	if d := w.config.SendInterval - time.Since(w.lastSend); d > 0 {
		if !sleepCtx(w.ctx, d) {
			return errStopped
		}
	}
	w.lastSend = time.Now()
	return nil
}

// sendChunk sends one message: a 2-byte length of the chunk, then the chunk,
// packed into cursor integers. The length lets the peer strip the zero
// padding exactly before stitching the byte stream back.
func (w *cupsWS) sendChunk(chunk []byte) error {
	return w.sendChunkID(chunk, w.nextID())
}

// sendChunkID is sendChunk with the command id chosen by the caller, so the
// striped puller can track the id it just put in flight.
func (w *cupsWS) sendChunkID(chunk []byte, id int64) error {
	payload := make([]byte, 2+len(chunk))
	binary.BigEndian.PutUint16(payload[:2], uint16(len(chunk)))
	copy(payload[2:], chunk)
	width := bytesPerNumber
	if w.framed {
		width = stripedBytesPerNumber
	}
	return w.writeCursors(cursorsFromBytesWidth(payload, width), id)
}

func (w *cupsWS) writeCursors(cursors []map[string]interface{}, id int64) error {
	msg := map[string]interface{}{
		"rpc": map[string]interface{}{
			"method": "shared_editor_change_cursors",
			"data": map[string]interface{}{
				"cursors": cursors,
				"ranges":  []interface{}{},
				"room":    w.auth().roomUUID,
				"user":    w.auth().userUUID,
			},
		},
		"id": id,
	}
	return w.writeJSON(msg)
}

const (
	bytesPerNumber = 6 // Original format, also used by existing PHP exits.
	// On the striped wire a coordinate is two bytes of payload.
	stripedBytesPerNumber = 2
)

// What one change_cursors call may carry on the striped wire, as the live
// server limits it (measured 08.12.2026 with two users in one room):
//
//   - at most maxCursorsPerCall cursors. 128 were relayed whole; with the
//     129th the call was still answered "ok" and the room deleted a moment
//     later - every call after it was refused with "Нет доступа для
//     изменения данной комнаты" and the room's page was gone (404).
//   - every coordinate at most cursorNumberMax. 65535 was accepted for a
//     row and for a column alike; 99999 as a column and 500000 as a row each
//     cost the room the same way.
//
// The striped encoding used to put a marker at 1<<31 over a 15-bit guard
// band, to ride out the +/-10,000 relay jitter of that time. Both are over
// the limit now, and the jitter is gone with it: cursors arrive exact,
// whole and in order. A coordinate is simply 16 bits of the payload.
const (
	maxCursorsPerCall = 128
	cursorNumberMax   = 1<<16 - 1
)

// rpcInterval is the least gap between two change_cursors calls of one
// room. The server relays about eight calls a second per connection:
// measured at 7.8 a second every call arrived whole, at 10.8 half did and
// at 14.8 four in ten, each still answered "ok" (08.12.2026, 128 cursors a
// call). Sending faster only loses.
const rpcInterval = 140 * time.Millisecond

// ackInterval: how often a receiver acks while data flows. Every ack is a
// call on one of the receiver's rooms, out of the rpcInterval a room may
// make, and a request off the address's budget (rpcBudget) - which is also
// what its own data would draw, so the acks leave most of it to them.
const ackInterval = 250 * time.Millisecond

// rpcBudgetRate is how many requests a second a node makes by default, all
// its rooms together: under the server's ~18, room for the keep-alives.
const rpcBudgetRate = 15.0

// rpcRateSetting is RPCRate's default; CUPS_RPC_RATE (requests a second)
// overrides it.
func rpcRateSetting() float64 {
	if n, err := strconv.ParseFloat(os.Getenv("CUPS_RPC_RATE"), 64); err == nil && n != 0 {
		return n
	}
	return 0
}

// rpcBudget is what one address may ask of the server. Its requests are
// counted together over every connection of the address, on top of the
// rpcInterval each one keeps to. Measured 08.12.2026: four connections
// sending about 23 calls a second in all ran free for 50 s, were refused
// for 25, ran free for 30, were refused again - about 1100 requests a
// minute - while one connection at 7 a second was never refused. Over the
// mark every request is answered "429 Превышено допустимое число отправок
// запроса", the piece it carried is not relayed, and the connections were
// closed a little later. So the rooms draw from one bucket, and a refusal
// stops them all: going on asking draws more refusals, and a resend costs
// a request as well.
//
// The two runs of 08.12 and one of 09.12 (two rooms at 15.8 calls a second,
// refused after 34 s) fit a bucket of about 500 requests filled at about
// 12.5 a second, while one connection at 8 a second was never refused in
// 1214 calls (09.12). A refused request is not free: asked again every
// 250 ms, the server kept refusing for 15-20 s.
type rpcBudget struct {
	rate float64 // requests a second
	// cap is the most requests saved up at once: a second's worth, unless a
	// node is let to spend the server's own stock (newCodeBudget).
	cap float64
	// What follows a refusal when cut is set: one pause of this long instead
	// of the steps of rpcPauseFirst, the rate cut by cut of itself down to
	// half of base, and brought back towards base by a tenth every
	// rpcPauseReset without a refusal.
	pause     time.Duration
	cut, base float64

	mu          sync.Mutex
	tokens      float64
	at          time.Time
	pauseTill   time.Time
	lastRefusal time.Time
	pauses      int
}

// rpcPauseFirst is how long every room waits after the server's first 429,
// twice as long after the next; rpcPauseSteps is the longest that gets. The
// server keeps refusing for about half a minute.
const (
	rpcPauseFirst = 10 * time.Second
	rpcPauseSteps = 3
	rpcPauseReset = time.Minute
)

// newRPCBudget: rate 0 is the default, below 0 no limit at all (nil).
func newRPCBudget(rate float64) *rpcBudget {
	if rate < 0 {
		return nil
	}
	if rate == 0 {
		rate = rpcBudgetRate
	}
	return &rpcBudget{rate: rate, cap: rate, tokens: rate}
}

// The text channel keeps to the same bucket with far fewer, far larger
// calls (code.go), so it starts with a stock to take at once and a rate to
// keep to once that is spent: 11 of the server's 12.5 a second, and 300 of
// its 500 at once - the rest stays for the requests of the other kind (the
// acks, the pings) and for a fresh start after a long transfer.
// CUPS_CODE_RATE (calls a second) and CUPS_CODE_BURST (calls) override.
const (
	codeBudgetRate  = 11.0
	codeBurstCalls  = 300
	codeRefusePause = 1500 * time.Millisecond
	codeRateCut     = 0.15
)

// newCodeBudget is the bucket the rooms of the text channel draw from. A
// rate above zero is the node's own setting (RPCRate); nil leaves the rooms
// free, as in tests.
func newCodeBudget(rate float64) *rpcBudget {
	if rate < 0 {
		return nil
	}
	if n, err := strconv.ParseFloat(os.Getenv("CUPS_CODE_RATE"), 64); err == nil && n > 0 {
		rate = n
	} else if rate == 0 {
		rate = codeBudgetRate
	}
	burst := float64(codeBurstCalls)
	if n := envInt("CUPS_CODE_BURST"); n > 0 {
		burst = float64(n)
	}
	return &rpcBudget{rate: rate, cap: burst, pause: codeRefusePause, cut: codeRateCut, base: rate, tokens: burst}
}

// stocked says whether a good part of the budget's stock is still to spend:
// a transfer that begins now runs at the rooms' speed, not the rate's.
func (b *rpcBudget) stocked() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.tokens >= b.cap/4
}

// rateNow is the rate the budget keeps to just now.
func (b *rpcBudget) rateNow() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.rate
}

// wait blocks until the caller may send one request; false if ctx ended
// first.
func (b *rpcBudget) wait(ctx context.Context) bool {
	for {
		d := b.delay()
		if d <= 0 {
			return true
		}
		if !sleepCtx(ctx, d) {
			return false
		}
	}
}

// delay takes the next request's turn and says how long to wait for it. A
// second's worth of turns may be saved up, no more - or as much as the
// budget's cap says.
func (b *rpcBudget) delay() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	if now.Before(b.pauseTill) {
		return b.pauseTill.Sub(now)
	}
	if b.cut > 0 && b.rate < b.base && !b.lastRefusal.IsZero() && now.Sub(b.lastRefusal) >= rpcPauseReset {
		b.rate = min(b.rate*1.1, b.base)
		b.lastRefusal = now
	}
	if b.at.IsZero() {
		b.at = now
	}
	b.tokens = min(b.tokens+b.rate*now.Sub(b.at).Seconds(), b.cap)
	b.at = now
	if b.tokens >= 1 {
		b.tokens--
		return 0
	}
	return time.Duration((1 - b.tokens) / b.rate * float64(time.Second))
}

// refused notes the server's 429 to one of our requests and returns how long
// the rooms wait from now. What was already in flight on the other rooms
// comes back refused within a second: that is the same refusal.
func (b *rpcBudget) refused(now time.Time) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if now.Sub(b.lastRefusal) >= time.Second {
		if now.Sub(b.lastRefusal) > rpcPauseReset {
			b.pauses = 0
		}
		b.pauses = min(b.pauses+1, rpcPauseSteps)
		wait := rpcPauseFirst << (b.pauses - 1)
		if b.pause > 0 {
			wait = b.pause
		}
		if till := now.Add(wait); till.After(b.pauseTill) {
			b.pauseTill = till
		}
	}
	b.lastRefusal, b.tokens = now, 0
	if b.cut > 0 {
		// A node with a stock to spend has run the server's bucket dry:
		// nothing accrues while its rooms wait, and it asks slower.
		b.at = b.pauseTill
		b.rate = max(b.rate*(1-b.cut), b.base/2)
	}
	return b.pauseTill.Sub(now)
}

// cursorsFromBytes packs a blob into {row, column} integer pairs. The data
// rides in the numbers because cups.online rejects a non-numeric column but
// relays a cursor array of integers verbatim and in order. Trailing padding is
// zero, which the length-prefixed framing on the far side reads as "no more
// packets" and stops.
func cursorsFromBytes(blob []byte) []map[string]interface{} {
	return cursorsFromBytesWidth(blob, bytesPerNumber)
}

func cursorsFromBytesWidth(blob []byte, width int) []map[string]interface{} {
	nums := packNumbersWidth(blob, width)
	cursors := make([]map[string]interface{}, 0, (len(nums)+1)/2)
	for i := 0; i < len(nums); i += 2 {
		c := map[string]interface{}{"row": nums[i], "column": uint64(0)}
		if i+1 < len(nums) {
			c["column"] = nums[i+1]
		}
		cursors = append(cursors, c)
	}
	return cursors
}

// packNumbers cuts a blob into big-endian bytesPerNumber-byte integers, the
// last one zero-padded.
func packNumbers(blob []byte) []uint64 {
	return packNumbersWidth(blob, bytesPerNumber)
}

func packNumbersWidth(blob []byte, width int) []uint64 {
	n := (len(blob) + width - 1) / width
	out := make([]uint64, n)
	for i := range out {
		var v uint64
		for j := 0; j < width; j++ {
			v <<= 8
			if idx := i*width + j; idx < len(blob) {
				v |= uint64(blob[idx])
			}
		}
		out[i] = v
	}
	return out
}

// bytesFromNumbers reverses packNumbers.
func bytesFromNumbers(nums []uint64) []byte {
	return bytesFromNumbersWidth(nums, bytesPerNumber)
}

func bytesFromNumbersWidth(nums []uint64, width int) []byte {
	out := make([]byte, 0, len(nums)*width)
	for _, v := range nums {
		var b [bytesPerNumber]byte
		for j := width - 1; j >= 0; j-- {
			b[j] = byte(v)
			v >>= 8
		}
		out = append(out, b[:width]...)
	}
	return out
}

// asCursorInt reads a JSON number back as an integer. Values stay under 2^48,
// which float64 (how encoding/json hands back a number) holds exactly.
func asCursorInt(v interface{}) (uint64, bool) {
	f, ok := v.(float64)
	if !ok || f < 0 {
		return 0, false
	}
	return uint64(f), true
}

func (w *cupsWS) handleMessage(raw []byte) {
	for _, line := range splitFrame(raw) {
		w.handleReply(line)
	}
}

// handleReply handles one message: a server ping, or a push that may carry
// a batch from the peer.
func (w *cupsWS) handleReply(raw []byte) {
	if isPing(raw) {
		_ = w.writeRaw([]byte("{}"))
		return
	}
	var obj map[string]interface{}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return
	}
	if w.code {
		if idf, ok := obj["id"].(float64); ok && w.answerCode(int64(idf), obj, nil) {
			return // the reply to a call of the text channel
		}
	}
	// A reply to one of our cursor RPCs (ok or error) frees a slot in the
	// ack gate and wakes the puller. Keepalive and handshake replies carry
	// ids too but are not in dataIDs, so they're left alone.
	if idf, ok := obj["id"].(float64); ok {
		if _, had := w.dataIDs.LoadAndDelete(int64(idf)); had {
			if w.inflight.Add(-1) < 0 {
				w.inflight.Store(0)
			}
			select {
			case w.wake <- struct{}{}:
			default:
			}
		}
	}
	if e, ok := obj["error"]; ok {
		// A message of ours the server would not take (it never reached the
		// peer): the stripe resends its pieces; worth seeing when it happens.
		if n := w.stats.rpcErrors.Add(1); n == 1 || n%100 == 0 {
			utils.Debugf("[CUPS] room %s turned down a message (%d so far): %v", shortRoom(w.roomUUID), n, e)
		}
		if b := w.budget; b != nil {
			if code, _ := e.(map[string]interface{})["code"].(float64); code == 429 {
				d := b.refused(time.Now())
				utils.Debugf("[CUPS] сервер отказал этому адресу в запросах (429): комнаты ждут ещё %.0f с", d.Seconds())
			}
		}
		return
	}
	push, ok := obj["push"].(map[string]interface{})
	if !ok {
		return
	}
	pub, _ := push["pub"].(map[string]interface{})
	data, _ := pub["data"].(map[string]interface{})
	if data == nil {
		return
	}
	if t, _ := data["type"].(string); w.code && (t == "code_update" || t == "room_update") {
		w.readCode(data)
		return
	}
	if t, _ := data["type"].(string); t != "cursors_update" {
		return
	}
	payload, _ := data["payload"].(map[string]interface{})
	if payload == nil {
		return
	}
	sender, _ := payload["user_uuid"].(string)
	if sender == w.auth().userUUID {
		return
	}
	cursors, _ := payload["cursors"].([]interface{})
	if len(cursors) == 0 {
		return
	}
	// Rebuild the blob from the cursor integers, two per cursor in order, the
	// reverse of cursorsFromBytes.
	nums := make([]uint64, 0, len(cursors)*2)
	for _, c := range cursors {
		m, _ := c.(map[string]interface{})
		if m == nil {
			return
		}
		row, ok := asCursorInt(m["row"])
		if !ok {
			return
		}
		col, _ := asCursorInt(m["column"])
		nums = append(nums, row, col)
	}
	width := bytesPerNumber
	if w.framed {
		// Striped wire: two bytes per coordinate, none above the limit a
		// sender of this wire keeps to. Anything else is not ours.
		width = stripedBytesPerNumber
		for _, v := range nums {
			if v > cursorNumberMax {
				return
			}
		}
	}
	decoded := bytesFromNumbersWidth(nums, width)
	// Strip the padding: the first two bytes are how many real bytes follow.
	if len(decoded) < 2 {
		return
	}
	dataLen := int(binary.BigEndian.Uint16(decoded[:2]))
	if 2+dataLen > len(decoded) {
		return
	}
	if dataLen == 0 {
		return
	}
	chunk := decoded[2 : 2+dataLen]
	if w.framed {
		w.readWhole(chunk)
		return
	}

	// Append to the running stream and pull out whole packets; a packet split
	// across messages completes once the rest of it arrives.
	if w.recvBufs == nil {
		w.recvBufs = make(map[string][]byte)
		w.recvSince = make(map[string]time.Time)
	}
	now := cupsNow()
	// A packet whose rest never came (a message of the sender's batch was
	// lost) would hold the stream out of sync until some length happened to
	// line it up again, and everything the sender sent meanwhile was lost.
	// A batch comes as a burst of messages a pacing interval apart, so a part
	// still waiting after StreamResyncAfter is given up and this message
	// starts the stream afresh: the first message of every batch begins at a
	// packet boundary.
	pending := len(w.recvBufs[sender]) > 0
	if pending && w.config.StreamResyncAfter > 0 && now.Sub(w.recvSince[sender]) > w.config.StreamResyncAfter {
		utils.Debugf("[CUPS] recv %s: %d bytes of a packet never completed, starting the stream afresh", w.roomUUID, len(w.recvBufs[sender]))
		delete(w.recvBufs, sender)
		pending = false
	}
	buf := append(w.recvBufs[sender], chunk...)
	adv, count, total := 0, 0, 0
	for len(buf)-adv >= 2 {
		ln := int(binary.BigEndian.Uint16(buf[adv : adv+2]))
		if ln == 0 {
			// Not a real length - the stream is out of sync; drop it.
			adv = len(buf)
			break
		}
		if len(buf)-adv < 2+ln {
			break // rest of this packet hasn't arrived yet
		}
		pkt := buf[adv+2 : adv+2+ln]
		if w.onData != nil {
			w.onData(pkt)
		}
		adv += 2 + ln
		count++
		total += ln
	}
	// Keep only the unconsumed tail. onData ran already, so moving the bytes
	// now can't disturb a packet still in flight. A member with nothing
	// pending holds no buffer, so members who left cost nothing.
	rest := append(buf[:0], buf[adv:]...)
	switch {
	case len(rest) == 0:
		delete(w.recvBufs, sender)
		delete(w.recvSince, sender)
	case len(rest) > w.config.MaxPayloadBytes+w.config.MaxMessageData:
		// A stream that never yields a packet must not grow without bound.
		utils.Debugf("[CUPS] recv stream out of sync (%s), resetting", w.roomUUID)
		delete(w.recvBufs, sender)
		delete(w.recvSince, sender)
	default:
		w.recvBufs[sender] = rest
		// A new part of a packet starts its clock; the rest of the same one keeps it.
		if !pending || count > 0 {
			w.recvSince[sender] = now
		}
	}
	if count > 0 {
		w.stats.packetsRecv.Add(uint64(count))
		w.stats.bytesRecv.Add(uint64(total))
		w.stats.batchesRecv.Add(1)
	}
}

// readWhole hands on the packets of one message on the striped wire, where a
// message holds whole packets only (pullLoop).
func (w *cupsWS) readWhole(chunk []byte) {
	count, total := 0, 0
	for len(chunk) >= 2 {
		ln := int(binary.BigEndian.Uint16(chunk))
		if ln == 0 || 2+ln > len(chunk) {
			break
		}
		if w.onData != nil {
			w.onData(chunk[2 : 2+ln])
		}
		chunk = chunk[2+ln:]
		count++
		total += ln
	}
	if count > 0 {
		w.stats.packetsRecv.Add(uint64(count))
		w.stats.bytesRecv.Add(uint64(total))
		w.stats.batchesRecv.Add(1)
	}
}

func (w *cupsWS) Send(data []byte) error {
	select {
	case w.sendQueue <- data:
		return nil
	case <-w.ctx.Done():
		return errStopped
	}
}

// ---- Transport ----

type CupsonlineTransport struct {
	*transport.BaseTransport

	baseURL string
	// roomIDs are the rooms to join, from --url. Empty on an exit node
	// means "create new ones"; a client can't start without them.
	roomIDs   []string
	config    CupsonlineConfig
	isClient  bool
	clientErr error
	// striped: the rooms are the lanes of a stripe (the list says so, or an
	// exit creates new rooms); otherwise frames go round-robin, the old wire.
	striped bool
	// code: the rooms carry the tunnel in their text (code.go). A stripe too.
	code   bool
	stripe atomic.Pointer[transport.StripedTransport]
	// budget is the requests this node may make, one for all its rooms.
	budget *rpcBudget

	// roomList is the packed list of the rooms this transport keeps
	// channels to, as clients need it in --url; "" until Start got them.
	roomsMu    sync.Mutex
	roomList   string
	onRoomList func(packed string)

	// ctx ends with Stop and takes every room's goroutines down with it.
	ctx    context.Context
	cancel context.CancelFunc

	wss []*cupsWS
	// rr round-robins outbound frames across the connected rooms; see Send.
	rr atomic.Uint32

	statsStart time.Time
}

// IsClient reports whether the transport joins an exit's rooms rather than
// creating its own.
func (t *CupsonlineTransport) IsClient() bool { return t.isClient }

func NewCupsonlineTransport(rawURL string, cfg transport.TransportConfig, isClient bool) *CupsonlineTransport {
	ctx, cancel := context.WithCancel(context.Background())
	t := &CupsonlineTransport{
		BaseTransport: transport.NewBaseTransport(cfg),
		config:        DefaultCupsonlineConfig(),
		isClient:      isClient,
		ctx:           ctx,
		cancel:        cancel,
		statsStart:    time.Now(),
	}

	t.config.Network = cfg.Network
	t.baseURL = baseRoomURL
	// Measuring knobs: CUPS_SEND_MS (SendInterval), CUPS_MSG_BYTES
	// (MaxMessageData, at most 12288: the stripe's pieces are cut for it).
	if ms := envInt("CUPS_SEND_MS"); ms > 0 {
		t.config.SendInterval = time.Duration(ms) * time.Millisecond
	}
	if n := envInt("CUPS_MSG_BYTES"); n >= 2048 && n <= 12288 {
		t.config.MaxMessageData = n
	}
	// CUPS_WINDOW overrides the ack gate's depth (0 turns it off).
	if s := os.Getenv("CUPS_WINDOW"); s != "" {
		if n, err := strconv.Atoi(s); err == nil && n >= 0 {
			t.config.SendWindow = n
		}
	}
	// CUPS_ROOMS sets how many rooms a fresh exit creates (= stripe lanes).
	// Each room relays ~130-200 KB/s, so throughput scales with rooms; the
	// client follows whatever list the exit prints.
	if n := envInt("CUPS_ROOMS"); n > 0 && n <= transport.MaxLanes() {
		t.config.NumRooms = n
	}
	// Both roles accept a room list: the client always needs one, and an
	// exit node given one re-joins those rooms instead of creating new
	// ones, so a restart doesn't hand the phone a new string every time.
	t.roomIDs, t.striped, t.code = parseRoomsText(rawURL)
	if len(t.roomIDs) == 0 && !isClient {
		t.striped = stripeNewRooms()
		// CUPS_CODE=1: the new rooms carry the tunnel in their text (code.go).
		// Off until the wire has been measured live on its own; a list of
		// that kind says so itself, whatever this says.
		t.code = t.striped && os.Getenv("CUPS_CODE") == "1"
	}
	if isClient && len(t.roomIDs) == 0 {
		t.clientErr = fmt.Errorf("client mode: --url must contain base64 room list")
	}
	return t
}

// roomSlot is one room the transport will keep a channel to.
type roomSlot struct {
	id   string
	auth *cupsAuth // nil if it couldn't be entered yet
	err  error     // why it couldn't
}

func (t *CupsonlineTransport) Start() error {
	if t.clientErr != nil {
		return t.clientErr
	}
	if err := t.BaseTransport.Start(); err != nil {
		return err
	}

	slots, err := t.enterRooms()
	if err != nil {
		return err
	}
	if t.ctx.Err() != nil {
		return errStopped
	}
	t.budget = newRPCBudget(t.config.RPCRate)
	if t.code {
		t.budget = newCodeBudget(t.config.RPCRate)
	}

	joinedAt := time.Now()
	wss := make([]*cupsWS, len(slots))
	for i, s := range slots {
		ws := &cupsWS{
			idx:         i,
			roomUUID:    s.id,
			joinedAt:    joinedAt,
			goneDelay:   t.config.RoomGoneRetryMin,
			onRoomState: t.reportRooms,
			config:      t.config,
			ctx:         t.ctx,
			sendQueue:   make(chan []byte, t.config.SendQueueSize),
			wake:        make(chan struct{}, 1),
			window:      t.config.SendWindow,
			framed:      t.striped,
			budget:      t.budget,
			stats:       &channelStats{idx: i, roomUUID: s.id},
		}
		if t.code {
			// One text, one writer: the exit the even rooms, the client the odd.
			// The budget stays: a call of the text channel is a request like
			// any other on the server's count for this address.
			ws.code = true
			ws.writer = (i%2 == 0) != t.isClient
		}
		// Command ids 1 and 2 are connect and subscribe.
		ws.rpcID.Store(2)
		if s.auth != nil {
			ws.authPtr.Store(s.auth)
			ws.session = s.auth.httpClient
		}
		// Already reported by enterRooms; run() only probes it now and then.
		ws.dead.Store(errors.Is(s.err, errRoomGone))
		ws.onData = t.CallReceive
		wss[i] = ws
	}
	t.wss = wss
	if t.striped {
		// Wires every room in as a lane (sets each one's pull) before the
		// send loops start, so they come up pulling.
		if err := t.startStripe(); err != nil {
			return err
		}
	}
	for _, ws := range wss {
		go ws.run()
		go ws.sendLoop()
	}

	utils.Debugf("[CUPS] transport started: %d channels, striped=%v", len(t.wss), t.striped)
	t.SetConnected(true)

	go t.statsLoop()
	return nil
}

// enterRooms joins the rooms from --url, or, on an exit node without them,
// creates new ones and prints the string for the client.
func (t *CupsonlineTransport) enterRooms() ([]roomSlot, error) {
	if len(t.roomIDs) > 0 {
		slots := t.joinListed()
		joined, allGone := 0, true
		for _, s := range slots {
			if s.auth != nil {
				joined++
			} else if !errors.Is(s.err, errRoomGone) {
				allGone = false
			}
		}
		if t.ctx.Err() != nil {
			return nil, errStopped
		}
		utils.Infof("[CUPS] Cups: зашли в %d из %d комнат", joined, len(slots))
		// The rooms that failed get a channel all the same and keep being
		// retried. Dropping them left the peer's traffic in those rooms with
		// nobody listening.
		if joined > 0 {
			t.setRoomList(t.roomIDs)
			return slots, nil
		}
		switch {
		case t.isClient && allGone:
			utils.Infof("[ERROR] Cups: все комнаты закрыты - пересоздайте комнаты на ноде (запуск без --url) и обновите строку в профиле")
			return nil, fmt.Errorf("no rooms joined: all rooms are gone")
		case t.isClient:
			utils.Infof("[ERROR] Cups: ни одна комната не отвечает - проверьте сеть")
			return nil, fmt.Errorf("no rooms joined")
		case !allGone:
			// New rooms because of a network hiccup would cost the phone its
			// string for nothing. Fail, and let the restart try again.
			utils.Infof("[ERROR] Cups: сохранённые комнаты не отвечают - новые не создаю, чтобы строка на телефоне осталась прежней")
			return nil, fmt.Errorf("saved rooms unreachable")
		}
		utils.Infof("[ERROR] Cups: сохранённые комнаты закрыты, создаю новые - строку на телефоне нужно будет заменить")
	}

	auths, err := createRooms(t.ctx, t.baseURL, t.config.NumRooms, t.config.RoomCreatePause)
	if err != nil {
		return nil, fmt.Errorf("create rooms: %w", err)
	}
	slots := make([]roomSlot, len(auths))
	ids := make([]string, len(auths))
	for i, a := range auths {
		slots[i] = roomSlot{id: a.roomUUID, auth: a}
		ids[i] = a.roomUUID
	}
	fmt.Printf("\n=== COPY THIS TO CLIENT ===\n")
	fmt.Printf("%s\n", t.packRooms(ids))
	fmt.Printf("===========================\n")
	fmt.Printf("Save it and pass it back as --url to reuse these rooms after a restart.\n\n")
	t.setRoomList(ids)
	return slots, nil
}

// packRooms is the room list as clients need it: in the format of the wire
// this node runs over the rooms.
func (t *CupsonlineTransport) packRooms(ids []string) string {
	if t.code {
		return transport.PackTextRooms(ids)
	}
	return transport.PackRooms(ids, t.striped)
}

// RoomList is the packed list of the rooms this transport keeps channels
// to, the --url a client needs: the rooms an exit created, or re-joined from
// its own --url. "" until Start has entered or created them.
func (t *CupsonlineTransport) RoomList() string {
	t.roomsMu.Lock()
	defer t.roomsMu.Unlock()
	return t.roomList
}

// OnRoomList calls f with the new list whenever RoomList changes, e.g. when
// a start that failed is retried and creates the rooms after all.
func (t *CupsonlineTransport) OnRoomList(f func(packed string)) {
	t.roomsMu.Lock()
	t.onRoomList = f
	t.roomsMu.Unlock()
}

func (t *CupsonlineTransport) setRoomList(ids []string) {
	packed := t.packRooms(ids)
	t.roomsMu.Lock()
	changed := packed != t.roomList
	t.roomList = packed
	f := t.onRoomList
	t.roomsMu.Unlock()
	if changed && f != nil {
		f(packed)
	}
}

// joinListed enters all the listed rooms at once rather than one by one: on
// a phone each join is two round trips, and Start blocks the app until
// they're done.
func (t *CupsonlineTransport) joinListed() []roomSlot {
	slots := make([]roomSlot, len(t.roomIDs))
	var wg sync.WaitGroup
	for i, id := range t.roomIDs {
		slots[i].id = id
		wg.Add(1)
		go func() {
			defer wg.Done()
			slots[i].auth, slots[i].err = joinRoom(t.ctx, id, nil)
		}()
	}
	wg.Wait()
	for _, s := range slots {
		if s.err != nil && t.ctx.Err() == nil {
			utils.Infof("[ERROR] Cups: не удалось зайти в комнату %s: %v", shortRoom(s.id), s.err)
		}
	}
	return slots
}

// Stop can come at any time, even before Start is done, and more than once.
func (t *CupsonlineTransport) Stop() error {
	t.cancel()
	t.SetConnected(false)
	if st := t.stripe.Load(); st != nil {
		_ = st.Stop()
	}
	return t.BaseTransport.Stop()
}

// Send spreads frames across all the connected rooms, round-robin, so the
// four channels carry the load together instead of one. It can't keep a flow
// in one room - what arrives here is already a codec frame mixing many flows,
// with no IP header to hash - so frames from different rooms can arrive out of
// order; a whole frame always stays within one room (reassembly is per-room),
// and TCP above puts the rest back in order. A frame is never split across
// rooms.
func (t *CupsonlineTransport) Send(data []byte) error {
	if len(data) > t.config.MaxPayloadBytes {
		return fmt.Errorf("cups: посылка %d байт больше предела %d", len(data), t.config.MaxPayloadBytes)
	}
	if st := t.stripe.Load(); st != nil {
		return st.Send(data)
	}
	ws := t.pickRoom()
	if ws == nil {
		return errNoRoom
	}
	return ws.Send(data)
}

// pickRoom returns the next connected room in round-robin order, or nil when
// none is up.
func (t *CupsonlineTransport) pickRoom() *cupsWS {
	n := len(t.wss)
	if n == 0 {
		return nil
	}
	start := int(t.rr.Add(1))
	for i := 0; i < n; i++ {
		ws := t.wss[(start+i)%n]
		if ws.connected.Load() {
			return ws
		}
	}
	return nil
}

func (t *CupsonlineTransport) Receive(callback func([]byte)) {
	t.BaseTransport.Receive(callback)
}

// IsConnected is true while at least one room's channel is up, so the app
// stops claiming "connected" once every room has gone away.
func (t *CupsonlineTransport) IsConnected() bool {
	if !t.BaseTransport.IsConnected() {
		return false
	}
	for _, ws := range t.wss {
		if ws.connected.Load() {
			return true
		}
	}
	return false
}

// reportRooms logs how many rooms are still alive whenever one of them
// closes or comes back.
func (t *CupsonlineTransport) reportRooms() {
	alive := 0
	for _, ws := range t.wss {
		if !ws.dead.Load() {
			alive++
		}
	}
	utils.Infof("[CUPS] Cups: живых комнат %d/%d", alive, len(t.wss))
	if alive == 0 {
		utils.Infof("[ERROR] Cups: все комнаты недоступны - пересоздайте комнаты на ноде (запуск без --url) и обновите строку в профиле")
	}
}

func (t *CupsonlineTransport) Stats() transport.TransportStats {
	var sent, recv, bytesSent, bytesRecv, reconnects uint64
	for _, ws := range t.wss {
		sent += ws.stats.packetsSent.Load()
		recv += ws.stats.packetsRecv.Load()
		bytesSent += ws.stats.bytesSent.Load()
		bytesRecv += ws.stats.bytesRecv.Load()
		reconnects += ws.stats.reconnects.Load()
	}
	base := t.BaseTransport.Stats()
	return transport.TransportStats{
		BytesSent:     bytesSent,
		BytesReceived: bytesRecv,
		PacketsSent:   sent,
		PacketsRecv:   recv,
		Reconnects:    reconnects,
		Connected:     t.IsConnected(),
		Uptime:        base.Uptime,
	}
}

// statsLoop — печатает per-channel статистику каждые StatsInterval секунд.
func (t *CupsonlineTransport) statsLoop() {
	tick := time.NewTicker(t.config.StatsInterval)
	defer tick.Stop()

	lastSent := make([]uint64, len(t.wss))

	lastMsgs := make([]uint64, len(t.wss))
	lastRecv := make([]uint64, len(t.wss))
	lastBytesSent := make([]uint64, len(t.wss))
	lastBytesRecv := make([]uint64, len(t.wss))
	var lastTotalSent, lastTotalRecv, lastTotalBytesSent, lastTotalBytesRecv uint64

	for {
		select {
		case <-t.ctx.Done():
			return
		case <-tick.C:
			var totalSent, totalRecv, totalBytesSent, totalBytesRecv uint64
			for i, ws := range t.wss {
				s := ws.stats.packetsSent.Load()
				r := ws.stats.packetsRecv.Load()
				bs := ws.stats.bytesSent.Load()
				br := ws.stats.bytesRecv.Load()

				dS := s - lastSent[i]
				dR := r - lastRecv[i]
				dBS := bs - lastBytesSent[i]
				dBR := br - lastBytesRecv[i]

				lastSent[i] = s
				lastRecv[i] = r
				lastBytesSent[i] = bs
				lastBytesRecv[i] = br

				totalSent += s
				totalRecv += r
				totalBytesSent += bs
				totalBytesRecv += br

				msgs := ws.stats.batchesSent.Load()
				dM := msgs - lastMsgs[i]
				lastMsgs[i] = msgs
				avgMsg := 0.0
				if dM > 0 {
					avgMsg = float64(dBS) / float64(dM)
				}
				utils.Debugf("[CH-%02d %s] msgs=%.1f/s avg=%.0fB inflight=%d  tx=%d pkt/s (%.1f KB/s)  rx=%d pkt/s (%.1f KB/s)  drop=%d  reconn=%d  conn=%v",
					i, shortRoom(ws.roomUUID),
					float64(dM)/t.config.StatsInterval.Seconds(), avgMsg, ws.inflight.Load(),
					dS/uint64(t.config.StatsInterval.Seconds()),
					float64(dBS)/t.config.StatsInterval.Seconds()/1024,
					dR/uint64(t.config.StatsInterval.Seconds()),
					float64(dBR)/t.config.StatsInterval.Seconds()/1024,
					ws.stats.dropped.Load(),
					ws.stats.reconnects.Load(),
					ws.connected.Load(),
				)
			}
			dtS := totalSent - lastTotalSent
			dtR := totalRecv - lastTotalRecv
			dtBS := totalBytesSent - lastTotalBytesSent
			dtBR := totalBytesRecv - lastTotalBytesRecv
			lastTotalSent = totalSent
			lastTotalRecv = totalRecv
			lastTotalBytesSent = totalBytesSent
			lastTotalBytesRecv = totalBytesRecv

			utils.Debugf("[CUPS-TOTAL] tx=%d pkt/s (%.1f KB/s)  rx=%d pkt/s (%.1f KB/s)  uptime=%v",
				dtS/uint64(t.config.StatsInterval.Seconds()),
				float64(dtBS)/t.config.StatsInterval.Seconds()/1024,
				dtR/uint64(t.config.StatsInterval.Seconds()),
				float64(dtBR)/t.config.StatsInterval.Seconds()/1024,
				time.Since(t.statsStart).Round(time.Second),
			)
		}
	}
}

func (t *CupsonlineTransport) RoomUUIDs() []string {
	out := make([]string, 0, len(t.wss))
	for _, ws := range t.wss {
		out = append(out, ws.roomUUID)
	}
	return out
}

// ---- helpers ----

func firstMatch(re *regexp.Regexp, s string) string {
	m := re.FindStringSubmatch(s)
	if len(m) < 2 {
		return ""
	}
	return m[1]
}

func originOf(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

func mustParseURL(rawURL string) *url.URL {
	u, err := url.Parse(rawURL)
	if err != nil {
		panic(err)
	}
	return u
}

// ---- CookieExchanger ----

// FetchCookies returns the cookies of the first room that has been entered,
// as name -> value. Every room keeps its own session (see cupsWS.session),
// so re-joining doesn't add a new participant; they all live on one site.
func (t *CupsonlineTransport) FetchCookies() (map[string]string, error) {
	u, err := url.Parse(baseRoomURL)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string)
	for _, ws := range t.wss {
		if a := ws.auth(); a != nil {
			for _, c := range a.httpClient.Jar.Cookies(u) {
				out[c.Name] = c.Value
			}
			break
		}
	}
	return out, nil
}

// ApplyCookies puts the provided values into every room's session and drops
// the connections, so they come back carrying them.
func (t *CupsonlineTransport) ApplyCookies(values map[string]string) error {
	if len(values) == 0 {
		return nil
	}
	u, _ := url.Parse(baseRoomURL)
	cookies := make([]*http.Cookie, 0, len(values))
	for k, v := range values {
		cookies = append(cookies, &http.Cookie{Name: k, Value: v, Path: "/"})
	}
	utils.Debugf("[CUPS] applied %d cookies, forcing reconnects", len(cookies))
	for _, ws := range t.wss {
		if a := ws.auth(); a != nil {
			a.httpClient.Jar.SetCookies(u, cookies)
		}
		if conn := ws.currentConn(); conn != nil {
			_ = conn.Close()
		}
	}
	return nil
}

// SetNumRooms sets how many rooms (avito: room pairs) an exit with no --url
// creates, before Start. A group of carriers gives each lane one.
func (t *CupsonlineTransport) SetNumRooms(n int) {
	if n > 0 {
		t.config.NumRooms = n
	}
}

// StripeOptions are the settings for a stripe over this carrier's rooms.
func StripeOptions() transport.StripeOptions { return stripeOptions }
