package yandex

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	mrand "math/rand"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

const (
	boardsBase = "boards.yandex.ru"
	boardsUA   = "Mozilla/5.0 (Linux; Android 15; Pixel 9) AppleWebKit/537.36 " +
		"(KHTML, like Gecko) Chrome/153.0.0.0 Mobile Safari/537.36"
	boardsSocketHostDefault = "socket33.boards.yandex.ru"

	// Heartbeat. Сервер шлёт engine.io ping "2" (pingInterval=25000,
	// pingTimeout=30000), мы отвечаем "3". Сами шлём только heartbeat в
	// namespace dashboard каждые 20с, чтобы NAT не рвал idle-соединение;
	// клиентский "2" сервер EIO=4 считает ошибкой и закрывает сокет.
	boardsPingInterval = 20 * time.Second

	// Дедлайн чтения в основном цикле. С запасом над boardsPingInterval.
	boardsReadDeadline = 90 * time.Second

	// Таймаут ожидания 431 в handshake. Доска отвечает 431 не сразу: 09.12.2026
	// он пришёл через 13,5 с после subscribe с домашней линии и позже 15 с
	// с датацентра - за 15 с транспорт не поднимался вовсе, переподключаясь
	// по кругу (клиент получал от SOCKS «host unreachable»). 24.11 и 06.12
	// хватало 3 с.
	boardsHandshakeWait = 45 * time.Second
)

// ---- внутренние типы ----

type boardsInfo struct {
	hash         string
	name         string
	userHash     string // payload.u из JWT
	jwt          string
	cookies      []*http.Cookie
	wsHost       string
	session      string // пустой до participant-connected/431
	dashboard    string
	currentSlide string
}

type boardsSession struct {
	Info    boardsInfo
	Conn    *websocket.Conn
	Queue   chan []byte
	writeMu sync.Mutex
	ack     atomic.Int64

	// participant — тот, что мы отправили в subscribe. Это userHash из JWT.
	participant atomic.Pointer[string]

	// creatorHash — серверный хэш (из participant-connected/431).
	creatorHash atomic.Pointer[string]

	// drops are the objects handed over and not deleted from the board yet,
	// one drop-objects for all of them when dropFlush fires (see dropLater).
	dropMu    sync.Mutex
	drops     []map[string]interface{}
	dropFlush *time.Timer

	// answers is where the read loop hands over the board's replies to the
	// data events, for the writer (see writerLoop); watched are the other
	// events whose reply is only logged.
	answers chan acked
	watchMu sync.Mutex
	watched map[int64]string
}

func (s *boardsSession) safeWrite(msgType int, data []byte) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.Conn.WriteMessage(msgType, data)
}

func shortStr(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

func (s *boardsSession) writeEventObj(ns string, obj interface{}) error {
	_, err := s.writeEvent(ns, obj)
	return err
}

// writeEvent sends an event to a namespace and returns the id the board's
// answer will carry (see handleAck).
func (s *boardsSession) writeEvent(ns string, obj interface{}) (int64, error) {
	payload, err := json.Marshal([]interface{}{ns, obj})
	if err != nil {
		return 0, err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	id := s.ack.Add(1) - 1
	return id, s.Conn.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf("42%d%s", id, payload)))
}

// writeFrame sends an event built by dataEvent.
func (s *boardsSession) writeFrame(frame string) error {
	return s.safeWrite(websocket.TextMessage, []byte(frame))
}

// watch asks for the board's reply to an event to be logged (drop-objects, heartbeat).
func (s *boardsSession) watch(id int64, kind string) {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	if len(s.watched) >= 2*boardsWatchedMax {
		for i := id - int64(len(s.watched)); i < id-int64(boardsWatchedMax); i++ {
			delete(s.watched, i)
		}
	}
	s.watched[id] = kind
}

// answer hands the board's reply of event id over: to the writer for a data
// event, to the log for a watched one.
func (s *boardsSession) answer(id int64, reply boardsReply) {
	s.watchMu.Lock()
	kind := s.watched[id]
	delete(s.watched, id)
	s.watchMu.Unlock()
	if kind == "" {
		select {
		case s.answers <- acked{id, reply}:
		default:
		}
		return
	}
	if reply.failed && utils.Throttled("boards.refused."+kind, 10*time.Second) {
		utils.Debugf("[BOARDS] the board refused %s: code %d %s %s", kind, reply.code, reply.security, reply.detail)
	}
}

func (s *boardsSession) writeRaw(raw string) error {
	return s.safeWrite(websocket.TextMessage, []byte(raw))
}

// boardsBatchBytes is the coalescing batch size for this carrier, and so the
// largest packet it puts into one board event. The board keeps a text object
// of 65536 characters of base64, 48 KB, and loses anything larger without a
// word - measured 09.12.2026: 48000-byte events arrived whole, 60000- and
// 96000-byte ones never did. 44 KB leaves room for the framing and the
// encryption. The board is paid per event as well as per byte (see
// boardsEventRate), so each event carries as much as it keeps.
// OPENFLUX_BATCH_BYTES overrides it (see transport.BatchSizeHinter).
const boardsBatchBytes = 44 << 10

// PreferredBatchBytes implements transport.BatchSizeHinter.
func (t *BoardsTransport) PreferredBatchBytes() int { return boardsBatchBytes }

// ---- транспорт ----

type BoardsTransport struct {
	*transport.BaseTransport

	url string

	session atomic.Pointer[boardsSession]

	onDataMu sync.RWMutex
	onData   func([]byte)

	closeOnce sync.Once
	done      chan struct{}

	// What the sessions received and deleted from the board, for the
	// periodic debug line (see writerLoop).
	rxEvents, rxBytes  atomic.Uint64
	dropCount, dropEvN atomic.Uint64

	cookieJar *cookiejar.Jar
	jarMu     sync.RWMutex

	errNotifier func(err error, transportName, url, html, reason string)
}

func NewBoardsTransport(rawURL string, config transport.TransportConfig) *BoardsTransport {
	jar, _ := cookiejar.New(nil)
	return &BoardsTransport{
		BaseTransport: transport.NewBaseTransport(config),
		url:           rawURL,
		done:          make(chan struct{}),
		cookieJar:     jar,
	}
}

// SetErrorNotifier installs a callback for out-of-band errors. Called once
// by the manager. Boards currently never returns sentinel errors from
// fetchDocInfo (its captcha path is the old showcaptchafast, which the
// internal PoW solver handles), but the hook is wired for parity with the
// other transports.
func (t *BoardsTransport) SetErrorNotifier(fn func(err error, transportName, url, html, reason string)) {
	t.errNotifier = fn
}

func (t *BoardsTransport) Start() error {
	if err := t.BaseTransport.Start(); err != nil {
		return err
	}
	hash := extractBoardsHash(t.url)
	if hash == "" {
		return fmt.Errorf("boards: no hash in URL %q", t.url)
	}

	name := randomGuestName()
	info, err := t.authorize(hash, name)
	if err != nil {
		return fmt.Errorf("boards auth: %w", err)
	}
	utils.Debugf("[BOARDS] auth OK: hash=%s name=%q userHash=%s dashboard=%q wsHost=%s",
		info.hash, info.name, info.userHash, info.dashboard, info.wsHost)

	t.closeOnce = sync.Once{}
	t.done = make(chan struct{})
	utils.SafeGo("boards.connect", func() { t.connectLoop(info) })

	return nil
}

func (t *BoardsTransport) Stop() error {
	t.closeOnce.Do(func() { close(t.done) })
	if s := t.session.Load(); s != nil && s.Conn != nil {
		s.Conn.Close()
	}
	t.SetConnected(false)
	return t.BaseTransport.Stop()
}

func (t *BoardsTransport) Send(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	s := t.session.Load()
	if s == nil {
		return fmt.Errorf("boards: no session")
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	select {
	case s.Queue <- cp:
		return nil
	case <-t.done:
		return fmt.Errorf("boards: closed")
	default:
		return fmt.Errorf("boards: queue full")
	}
}

func (t *BoardsTransport) Receive(cb func([]byte)) {
	t.onDataMu.Lock()
	t.onData = cb
	t.onDataMu.Unlock()
}

func (t *BoardsTransport) IsConnected() bool {
	return t.BaseTransport.IsConnected()
}

// ---- авторизация ----
//
// 1) GET /whiteboard/?hash=<hash>   → начальные cookies
//    (может редиректнуть на showcaptchafast — тогда проходим капчу)
// 2) POST /api request-guest-token  → Set-Cookie token_<hash>=<JWT>
// 3) POST /api get-whiteboard-info  → dashboard/current_slide/ws_host

// boardsOrigin holds the scheme+host for HTTP requests; overridden in unit tests.
var boardsOrigin = "https://" + boardsBase

// errCaptchaRequired — sentinel error: сервер требует капчу.
var errCaptchaRequired = fmt.Errorf("captcha required")

// getAllowCaptcha делает GET и следует за редиректами авторизации (до 10),
// но при редиректе на showcaptcha/showcaptchafast сразу возвращает errCaptchaRequired.
func (t *BoardsTransport) getAllowCaptcha(client *http.Client, u, hash string) error {
	currURL := u
	for hop := 0; hop < 10; hop++ {
		req, err := http.NewRequest("GET", currURL, nil)
		if err != nil {
			return err
		}
		req.Header.Set("User-Agent", boardsUA)
		req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
		req.Header.Set("Accept-Language", "en-US,en;q=0.9")
		req.Header.Set("Referer", boardsOrigin+"/guest/?hash="+hash)
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		loc := resp.Header.Get("Location")
		code := resp.StatusCode
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()

		if code >= 300 && code < 400 && loc != "" {
			if strings.Contains(loc, "showcaptcha") {
				utils.Debugf("[BOARDS] redirect to captcha: %s", shortStr(loc, 100))
				return errCaptchaRequired
			}
			nextURL, perr := req.URL.Parse(loc)
			if perr != nil {
				return perr
			}
			currURL = nextURL.String()
			continue
		}
		return nil
	}
	return fmt.Errorf("too many redirects")
}

func (t *BoardsTransport) authorize(hash, name string) (boardsInfo, error) {
	jar := t.jar()
	client := &http.Client{
		Jar:       jar,
		Transport: carrierTransport(t.network()),
		Timeout:   15 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	docURL := boardsOrigin + "/whiteboard/?hash=" + hash

	// GET whiteboard — может вернуть 302 на showcaptchafast или auth/update
	if err := t.getAllowCaptcha(client, docURL, hash); err != nil {
		if err == errCaptchaRequired {
			utils.Debugf("[BOARDS] captcha required, solving...")
			if _, cerr := solveCaptcha(docURL, jar, boardsUA); cerr != nil {
				return boardsInfo{}, fmt.Errorf("captcha solve: %w", cerr)
			}
			utils.Debugf("[BOARDS] captcha solved, re-fetching whiteboard")

			// После капчи повторяем GET /whiteboard — сервер выдаёт
			// свежие cookies, нужные для последующих /api запросов.
			if err := t.getAllowCaptcha(client, docURL, hash); err != nil && err != errCaptchaRequired {
				return boardsInfo{}, fmt.Errorf("GET whiteboard (post-captcha): %w", err)
			}
		} else {
			return boardsInfo{}, err
		}
	}

	guestErr := t.postAPI(client, hash, "request-guest-token",
		map[string]string{"name": name, "hash": hash})

	u, _ := url.Parse(boardsOrigin)
	var jwt, signedInToken string
	for _, c := range jar.Cookies(u) {
		switch c.Name {
		case "token_" + hash:
			jwt = c.Value
		case "token":
			signedInToken = c.Value
		}
	}
	if jwt == "" && signedInToken == "" && guestErr != nil {
		return boardsInfo{}, fmt.Errorf("request-guest-token: %w", guestErr)
	}

	state, infoErr := t.getWhiteboardInfo(client, hash)
	if jwt == "" {
		if signedInToken != "" && infoErr == nil {
			jwt = signedInToken
		} else if guestErr != nil {
			return boardsInfo{}, fmt.Errorf("request-guest-token: %w", guestErr)
		} else if infoErr != nil {
			return boardsInfo{}, fmt.Errorf("get-whiteboard-info: %w", infoErr)
		} else {
			return boardsInfo{}, fmt.Errorf("token_%s not found", hash)
		}
	}
	if infoErr != nil {
		utils.Debugf("[BOARDS] get-whiteboard-info failed: %v", infoErr)
	}
	payload := jwtPayload(jwt)
	userHash, _ := payload["u"].(string)

	var cookies []*http.Cookie
	cookies = append(cookies, jar.Cookies(u)...)

	wsHost := state["ws_host"]
	if wsHost == "" {
		wsHost = boardsSocketHostDefault
	}

	return boardsInfo{
		hash:         hash,
		name:         name,
		userHash:     userHash,
		jwt:          jwt,
		cookies:      cookies,
		wsHost:       wsHost,
		session:      "",
		dashboard:    state["dashboard"],
		currentSlide: state["current_slide"],
	}, nil
}

// apiRequest builds a POST /api call: the action and its content (JSON,
// base64-encoded) in a JSON body. The API used to take a form and now
// answers 415 "Request body must use a JSON Content-Type" to one.
func apiRequest(hash, action string, content interface{}) *http.Request {
	raw, _ := json.Marshal(content)
	body, _ := json.Marshal(map[string]string{
		"action":  action,
		"content": base64.StdEncoding.EncodeToString(raw),
	})
	req, _ := http.NewRequest("POST", boardsOrigin+"/api", bytes.NewReader(body))
	req.Header.Set("User-Agent", boardsUA)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Requested-With", "XMLHttpRequest")
	req.Header.Set("Accept", "application/json, text/javascript, */*; q=0.01")
	req.Header.Set("Referer", boardsOrigin+"/guest/?hash="+hash)
	req.Header.Set("Origin", boardsOrigin)
	return req
}

func boardsAPIError(action string, body []byte) error {
	var env struct {
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(body, &env) != nil || len(env.Error) == 0 || string(env.Error) == "null" {
		return nil
	}
	var obj struct {
		Code        int    `json:"code"`
		Description string `json:"description"`
	}
	if json.Unmarshal(env.Error, &obj) == nil && (obj.Code != 0 || obj.Description != "") {
		if obj.Description != "" {
			return fmt.Errorf("boards api %s error %d: %s", action, obj.Code, obj.Description)
		}
		return fmt.Errorf("boards api %s error %d", action, obj.Code)
	}
	var msg string
	if json.Unmarshal(env.Error, &msg) == nil && msg != "" {
		return fmt.Errorf("boards api %s error: %s", action, msg)
	}
	return fmt.Errorf("boards api %s error: %s", action, string(env.Error))
}

func (t *BoardsTransport) postAPI(client *http.Client, hash, action string, content interface{}) error {
	resp, err := client.Do(apiRequest(hash, action, content))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != 200 {
		n := len(body)
		if n > 200 {
			n = 200
		}
		return fmt.Errorf("status %d: %s", resp.StatusCode, string(body[:n]))
	}
	return boardsAPIError(action, body)
}

func (t *BoardsTransport) getWhiteboardInfo(client *http.Client, hash string) (map[string]string, error) {
	resp, err := client.Do(apiRequest(hash, "get-whiteboard-info", map[string]string{"hash": hash}))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	if apiErr := boardsAPIError("get-whiteboard-info", body); apiErr != nil {
		return nil, apiErr
	}

	var info struct {
		Presentation struct {
			Properties struct {
				CurrentSlide string `json:"current_slide"`
			} `json:"properties"`
			Items string `json:"items"`
		} `json:"presentation"`
		SocketServers []struct {
			IP string `json:"ip"`
		} `json:"socket_servers"`
	}
	if err := json.Unmarshal(body, &info); err != nil {
		return nil, err
	}
	out := map[string]string{}
	if info.Presentation.Properties.CurrentSlide != "" {
		out["current_slide"] = info.Presentation.Properties.CurrentSlide
		out["dashboard"] = info.Presentation.Properties.CurrentSlide
	}
	if info.Presentation.Items != "" {
		if rawItems, err := base64.StdEncoding.DecodeString(info.Presentation.Items); err == nil {
			var arr []map[string]interface{}
			if json.Unmarshal(rawItems, &arr) == nil && len(arr) > 0 {
				if h, _ := arr[0]["hash"].(string); h != "" && out["dashboard"] == "" {
					out["dashboard"] = h
					out["current_slide"] = h
				}
			}
		}
	}
	if len(info.SocketServers) > 0 {
		out["ws_host"] = info.SocketServers[0].IP
	}
	return out, nil
}

func jwtPayload(jwt string) map[string]interface{} {
	parts := strings.Split(jwt, ".")
	if len(parts) < 2 {
		return nil
	}
	pad := (4 - len(parts[1])%4) % 4
	b := parts[1] + strings.Repeat("=", pad)
	raw, err := base64.URLEncoding.DecodeString(b)
	if err != nil {
		return nil
	}
	var m map[string]interface{}
	_ = json.Unmarshal(raw, &m)
	return m
}

func extractBoardsHash(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Query().Get("hash")
}

func randomGuestName() string {
	var b [3]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("guest_%06x", time.Now().UnixNano()&0xffffff)
	}
	return "guest_" + hex.EncodeToString(b[:])
}

func randomHex(n int) string {
	buf := make([]byte, n/2)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%0*x", n, mrand.Int63())
	}
	return hex.EncodeToString(buf)
}

// ---- WS lifecycle ----

// boardsSocketURL is where a session dials; the scheme is overridden in unit
// tests, which run a board of their own on plain HTTP.
var boardsSocketURL = "wss://%s/socket.io/?EIO=4&transport=websocket"

func (t *BoardsTransport) connectLoop(info boardsInfo) {
	attempt := 0
	for {
		select {
		case <-t.done:
			return
		default:
		}
		began := time.Now()
		err := t.connectAndServe(info)
		lasted := time.Since(began)
		if err != nil {
			utils.Debugf("[BOARDS] ws error after %v: %v", lasted.Round(time.Second), err)
			if utils.Throttled("boards.drop", time.Minute) {
				utils.Infof("[BOARDS] connection to the board dropped after %v: %v; reconnecting", lasted.Round(time.Second), err)
			}
		}
		t.SetConnected(false)
		if lasted > time.Minute {
			// A session that held is not part of a failure streak.
			attempt = 0
		}
		select {
		case <-t.done:
			return
		case <-time.After(reconnectBackoffBoards(attempt)):
		}
		attempt++
		if attempt > 10 {
			attempt = 10
		}
	}
}

func reconnectBackoffBoards(n int) time.Duration {
	if n < 1 {
		n = 1
	}
	shift := n - 1
	if shift > 4 {
		shift = 4
	}
	d := 500 * time.Millisecond * time.Duration(1<<uint(shift))
	if d > 15*time.Second {
		d = 15 * time.Second
	}
	d += time.Duration(mrand.Int63n(int64(d/2) + 1))
	return d
}

func (t *BoardsTransport) connectAndServe(info boardsInfo) error {
	wsURL := fmt.Sprintf(boardsSocketURL, info.wsHost)

	header := http.Header{}
	header.Set("User-Agent", boardsUA)
	header.Set("Origin", "https://"+boardsBase)
	header.Set("Accept-Language", "en-US,en;q=0.9")

	var cookieParts []string
	for _, c := range info.cookies {
		cookieParts = append(cookieParts, c.Name+"="+c.Value)
	}
	if !strings.Contains(strings.Join(cookieParts, ";"), "token_"+info.hash) {
		cookieParts = append(cookieParts, "token_"+info.hash+"="+info.jwt)
	}
	header.Set("Cookie", strings.Join(cookieParts, "; "))

	dialer := websocket.Dialer{
		HandshakeTimeout: 15 * time.Second,
		NetDialContext:   dialIPv4FirstOn(t.network()),
	}
	utils.Debugf("[BOARDS] dial %s", wsURL)
	conn, resp, err := dialer.Dial(wsURL, header)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		return fmt.Errorf("dial %s (http %d): %w", wsURL, status, err)
	}
	utils.Debugf("[BOARDS] WS connected: %s", info.wsHost)

	participant := info.userHash
	creator := info.userHash
	sess := &boardsSession{
		Info:    info,
		Conn:    conn,
		Queue:   make(chan []byte, t.GetConfig().MaxQueueSize),
		answers: make(chan acked, 64),
		watched: map[int64]string{},
	}
	sess.participant.Store(&participant)
	sess.creatorHash.Store(&creator)
	t.session.Store(sess)

	if err := t.handshake(sess); err != nil {
		conn.Close()
		t.session.Store(nil)
		return fmt.Errorf("handshake: %w", err)
	}

	_ = conn.SetReadDeadline(time.Time{})

	t.SetConnected(true)
	utils.SafeGo("boards.writer", func() { t.writerLoop(sess) })

	// No client-side engine.io ping: in EIO=4 the server pings ("2") and the
	// client answers ("3", see handleMessage). A client "2" is an invalid
	// heartbeat direction to an engine.io v4 server, which then closes the
	// socket, so the old pingLoop dropped the board every
	// boardsPingInterval. The dashboard heartbeat below keeps it busy.
	kaStop := make(chan struct{})
	utils.SafeGo("boards.keepalive", func() { t.keepAliveLoop(sess, kaStop) })
	defer close(kaStop)

	for {
		select {
		case <-t.done:
			return nil
		default:
		}

		_ = conn.SetReadDeadline(time.Now().Add(boardsReadDeadline))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(boardsReadDeadline))

		t.handleMessage(sess, msg)
	}
}

func (t *BoardsTransport) handshake(sess *boardsSession) error {
	conn := sess.Conn
	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))

	if _, err := readRaw(conn); err != nil {
		return fmt.Errorf("engine.io hello: %w", err)
	}

	if err := sess.writeRaw("40"); err != nil {
		return err
	}
	if _, err := readRaw(conn); err != nil {
		return fmt.Errorf("socket.io connect ack: %w", err)
	}

	if err := sess.writeEventObj("im", map[string]interface{}{
		"operation": "subscribe", "user": nil,
	}); err != nil {
		return err
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		m, err := readRaw(conn)
		if err != nil {
			return fmt.Errorf("wait subscribed: %w", err)
		}
		if bytes.Contains(m, []byte(`"subscribed"`)) {
			break
		}
	}

	part := *sess.participant.Load()
	utils.Debugf("[BOARDS] subscribe-slide-dashboard participant=%s", shortStr(part, 8))
	if err := t.sendSubscribe(sess, part); err != nil {
		return err
	}

	_ = conn.SetReadDeadline(time.Now().Add(boardsHandshakeWait))
	deadline = time.Now().Add(boardsHandshakeWait)
	for time.Now().Before(deadline) {
		m, err := readRaw(conn)
		if err != nil {
			return fmt.Errorf("wait 431: %w", err)
		}
		t.handleMessage(sess, m)
		if bytes.HasPrefix(m, []byte("431[")) {
			break
		}
		if bytes.Contains(m, []byte(`"subscribed":true`)) &&
			bytes.Contains(m, []byte(`"dashboard_link"`)) {
			break
		}
	}

	_ = conn.SetReadDeadline(time.Time{})
	utils.Debugf("[BOARDS] handshake done")
	return nil
}

func readRaw(conn *websocket.Conn) ([]byte, error) {
	_, msg, err := conn.ReadMessage()
	if err != nil {
		return nil, err
	}
	return msg, nil
}

func (t *BoardsTransport) sendSubscribe(sess *boardsSession, participant string) error {
	data := map[string]interface{}{
		"session":      sess.Info.session,
		"dashboard":    sess.Info.dashboard,
		"presentation": sess.Info.hash,
		"properties": map[string]interface{}{
			"guest_mode":                     true,
			"guest_role":                     1,
			"guest_password":                 nil,
			"guest_password_expiration_date": nil,
			"current_slide":                  sess.Info.currentSlide,
		},
		"participant_team_role": -1,
		"participant":           participant,
		"options": map[string]interface{}{
			"type": "landing",
			"participant": map[string]interface{}{
				"hash":         participant,
				"partner":      "yandex",
				"userHash":     sess.Info.userHash,
				"name":         sess.Info.name,
				"additional":   map[string]interface{}{"guest": true},
				"module":       "yandex",
				"presentation": sess.Info.hash,
				"identityCandidates": map[string]interface{}{
					"uidHash":    nil,
					"legacyHash": participant,
					"uid":        nil,
					"partner":    "yandex",
				},
				"module_type":            "yandex",
				"participantCaptionName": sess.Info.name,
			},
			"intermediate": "",
			"device": map[string]interface{}{
				"screen":              "674 x 619",
				"screen_width":        674,
				"screen_height":       619,
				"browser":             "Chrome",
				"browserVersion":      "153.0.0.0",
				"browserMajorVersion": 153,
				"mobile":              true,
				"os":                  "Android",
				"osVersion":           "15",
				"osMajorVersion":      15,
				"cookies":             true,
				"flashVersion":        "no check",
				"agent":               "Chrome",
				"appVersion":          boardsUA,
				"userAgent":           boardsUA,
				"appName":             "Netscape",
				"platform":            "MacIntel",
			},
		},
	}
	return sess.writeEventObj("dashboard", map[string]interface{}{
		"action":      "subscribe-slide-dashboard",
		"data":        data,
		"participant": participant,
	})
}

// ---- отправка ----
//
// Канал — modify-objects. Создаём текстовый объект с payload в value.
// Сервер broadcast'ит как server-modify-objects, который обрабатывается
// в handleServerModifyObjects.

// What a board carries, measured 09.12.2026 with modify-objects written
// straight to the socket (TestLiveBoardsCapacity): everything, from one
// participant to another, up to about 750 KB of payload a second - 48 events
// of 16 KB, 16 of 48 KB, or 8 of four objects - and the delay grows from
// 140 ms to 340 ms on the way. A second sender shares that; a second receiver
// costs the sender nothing. Offered more, the board queues for seconds and
// loses most of it (1200 events a second: one in ten delivered, 7-9 s late),
// which is what the unpaced writer of 0.18.0 offered: 0.3-0.8 Mbit/s through
// the tunnel, the TCP inside it in recovery most of the time.
const (
	// Two buckets, so that neither limit of the board is exceeded whatever
	// the batch size: events a second (OPENFLUX_BOARDS_RATE) and payload
	// bytes a second (OPENFLUX_BOARDS_BPS), each with a burst of two large
	// events.
	boardsEventRate  = 48.0
	boardsEventBurst = 4
	boardsByteRate   = 720 * 1000
	boardsByteBurst  = 96 * 1024

	boardsWatchedMax = 128
	boardsTick       = 50 * time.Millisecond
	boardsLineEvery  = 5 * time.Second
)

// The board answers every event - the web client waits for the answer before
// it sends its next edit. boardsWindow is how many data events it may still
// owe an answer for, so that its queue cannot grow by ours. One that stays
// unanswered for boardsAckLate, or four round trips, is sent again up to
// boardsResends times; so is one it answers RATE_LIMITED (the web client
// waits 1, 2 and 4 s), after boardsLimitWait for as long. One left unanswered
// for boardsAckSilent while no other was answered means the board does not
// answer: nothing waits for it from then on. Variables for the tests.
var (
	boardsWindow    = 6
	boardsResends   = 3
	boardsAckLate   = 2 * time.Second
	boardsAckSilent = 6 * time.Second
	boardsLimitWait = 500 * time.Millisecond

	// boardsDropChunk objects, with boardsDropBytes of value among them, is
	// what one drop-objects deletes: the board closes the connection of a
	// participant that sends it a frame of about a megabyte, and an object
	// as it came is tens of kilobytes.
	boardsDropChunk = 100
	boardsDropBytes = 256 * 1024

	boardsRate = envFloatOr("OPENFLUX_BOARDS_RATE", boardsEventRate)
	boardsBPS  = envFloatOr("OPENFLUX_BOARDS_BPS", boardsByteRate)
	// boardsDropValues sends the objects to delete as they came, with their
	// values (OPENFLUX_BOARDS_DROP_VALUES=0 leaves the values out).
	boardsDropValues = os.Getenv("OPENFLUX_BOARDS_DROP_VALUES") != "0"
)

func envFloatOr(name string, def float64) float64 {
	if v := os.Getenv(name); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 {
			return f
		}
	}
	return def
}

// boardsReply is the board's answer to an event of ours, as the web client
// reads it: result, or an error - with securityCode RATE_LIMITED when the
// board took too much in too short a time and the event has to go again.
type boardsReply struct {
	failed           bool
	limited          bool
	code             int
	security, detail string
}

// acked is the answer to the event with that id.
type acked struct {
	id    int64
	reply boardsReply
}

// waiting is a packet on its way out; tries is how often the board did not
// take the event carrying it.
type waiting struct {
	pkt   []byte
	tries int
}

// sentEvent is a data event on the socket that the board has not answered yet.
type sentEvent struct {
	id    int64
	pkt   []byte
	at    time.Time
	tries int
}

// Whether the board answers data events: not known yet, it does, or it does
// not (see boardsAckSilent).
const (
	asksUnknown = iota
	asksYes
	asksNo
)

// sendGate paces one session's data by count and by bytes, and holds it back
// for a while after the board said RATE_LIMITED.
type sendGate struct {
	events, bytes float64
	at            time.Time
	pauseTill     time.Time
}

// delay is how long before an event of size bytes may go.
func (g *sendGate) delay(now time.Time, size int) time.Duration {
	if now.Before(g.pauseTill) {
		return g.pauseTill.Sub(now)
	}
	if g.at.IsZero() {
		g.at, g.events, g.bytes = now, boardsEventBurst, boardsByteBurst
	}
	dt := now.Sub(g.at).Seconds()
	g.events = min(g.events+boardsRate*dt, boardsEventBurst)
	g.bytes = min(g.bytes+boardsBPS*dt, boardsByteBurst)
	g.at = now
	byEvents := g.events
	byBytes := g.bytes / float64(min(max(size, 1), boardsByteBurst))
	switch {
	case byEvents >= 1 && byBytes >= 1:
		return 0
	case byEvents <= byBytes:
		return time.Duration((1 - byEvents) / boardsRate * float64(time.Second))
	default:
		return time.Duration((1 - byBytes) / boardsBPS * float64(min(max(size, 1), boardsByteBurst)) * float64(time.Second))
	}
}

// take pays for an event of size bytes.
func (g *sendGate) take(size int) {
	g.events--
	g.bytes -= float64(size)
}

func (g *sendGate) pause(d time.Duration) {
	if till := time.Now().Add(d); till.After(g.pauseTill) {
		g.pauseTill = till
	}
}

// boardsStat counts a writer's events since its last debug line.
type boardsStat struct {
	sent, answered, again, refused, lost int64
	bytes                                int64
}

func (t *BoardsTransport) writerLoop(sess *boardsSession) {
	var (
		gate   sendGate
		wait   []waiting    // packets to go out, what goes again first
		flight []*sentEvent // data events the board has not answered yet
		asks   = asksUnknown
		first  time.Time // when the first data event of this session left
		rtt    time.Duration
		st     boardsStat
		last   = time.Now()
		timer  = time.NewTimer(time.Hour)
	)
	defer timer.Stop()
	tick := time.NewTicker(boardsTick)
	defer tick.Stop()
	for {
		// What arrived meanwhile.
	queue:
		for {
			select {
			case pkt := <-sess.Queue:
				wait = append(wait, waiting{pkt: pkt})
			default:
				break queue
			}
		}
	answers:
		for {
			select {
			case a := <-sess.answers:
				flight, asks, rtt = t.answered(flight, a, &wait, &gate, &st, rtt, asks)
			default:
				break answers
			}
		}
		if asks == asksUnknown && !first.IsZero() && time.Since(first) >= boardsAckSilent && st.answered == 0 {
			utils.Debugf("[BOARDS] the board does not answer events: sending without repeats")
			asks, flight = asksNo, nil
		}
		flight, asks = t.overdue(flight, &wait, &st, asks, rtt)

		// What can go now.
		next := boardsLineEvery
		for len(wait) > 0 && (asks != asksYes || len(flight) < boardsWindow) {
			w := wait[0]
			if d := gate.delay(time.Now(), len(w.pkt)); d > 0 {
				next = d
				break
			}
			gate.take(len(w.pkt))
			wait[0] = waiting{}
			wait = wait[1:]
			if first.IsZero() {
				first = time.Now()
			}
			flight = t.sendData(sess, w, flight, &st, asks)
		}
		if utils.DebugEnabled() {
			if since := time.Since(last); since >= boardsLineEvery {
				t.line(&st, since, flight, wait, rtt, asks)
				last = time.Now()
			} else if gap := boardsLineEvery - since; gap < next {
				next = gap
			}
		}
		timer.Reset(next)
		select {
		case <-t.done:
			return
		case a := <-sess.answers:
			flight, asks, rtt = t.answered(flight, a, &wait, &gate, &st, rtt, asks)
		case pkt := <-sess.Queue:
			wait = append(wait, waiting{pkt: pkt})
		case <-tick.C:
		case <-timer.C:
		}
	}
}

// sendData writes the event carrying a packet and, unless the board is known
// not to answer, puts it among the unanswered.
func (t *BoardsTransport) sendData(sess *boardsSession, w waiting, flight []*sentEvent, st *boardsStat, asks int) []*sentEvent {
	id, frame, err := sess.dataEvent(w.pkt)
	if err == nil {
		err = sess.writeFrame(frame)
	}
	if err != nil {
		utils.Debugf("[BOARDS] notify-position: %v", err)
		st.lost++
		return flight
	}
	t.RecordSend(len(w.pkt))
	st.sent++
	st.bytes += int64(len(w.pkt))
	if asks == asksNo {
		return flight
	}
	return append(flight, &sentEvent{id: id, pkt: w.pkt, at: time.Now(), tries: w.tries})
}

// dataEvent is the modify-objects carrying one packet: the frame to write,
// and the id its answer will have. Payload передаём в _attributes_.value как
// base64; сервер broadcast'ит это как server-modify-objects.
func (s *boardsSession) dataEvent(pkt []byte) (int64, string, error) {
	obj := buildModifyObjects(base64.StdEncoding.EncodeToString(pkt), randomHex(32),
		mrand.Intn(2000), mrand.Intn(1200), *s.creatorHash.Load(), *s.participant.Load())
	payload, err := json.Marshal([]interface{}{"dashboard", obj})
	if err != nil {
		return 0, "", err
	}
	id := s.ack.Add(1) - 1
	return id, fmt.Sprintf("42%d%s", id, payload), nil
}

// buildModifyObjects is the modify-objects event carrying one packet as a
// text object whose value is the base64 payload. Pure, and exported through
// BoardsModifyObjects so the JS port can be compared with it byte for byte.
func buildModifyObjects(b64, objID string, x, y int, creator, participant string) map[string]interface{} {
	return map[string]interface{}{
		"action": "modify-objects",
		"data": map[string]interface{}{
			"objects": []map[string]interface{}{
				{
					"_attributes_": map[string]interface{}{
						"id":          objID,
						"value":       b64, // payload как base64
						"style":       "text;html=1;strokeColor=none;fillColor=none;align=left;verticalAlign=middle;whiteSpace=wrap;rounded=0;fontSize=1;",
						"vertex":      "1",
						"type":        "textbox",
						"creatorHash": creator,
						"parent":      "DASHBOARD",
						"index":       "1",
					},
					"mxGeometry": []map[string]interface{}{
						{
							"_attributes_": map[string]interface{}{
								"x":      fmt.Sprintf("%d", x),
								"y":      fmt.Sprintf("%d", y),
								"width":  "1",
								"height": "1",
								"as":     "geometry",
							},
						},
					},
					"hash": objID,
				},
			},
			"valueChanges": map[string]bool{
				objID: true,
			},
		},
		"participant": participant,
	}
}

// BoardsModifyObjects is the JSON of the dashboard event buildModifyObjects
// makes: ["dashboard", {...}], as it goes on the wire after the "42<ack>"
// prefix.
func BoardsModifyObjects(b64, objID string, x, y int, creator, participant string) []byte {
	body, _ := json.Marshal([]interface{}{"dashboard", buildModifyObjects(b64, objID, x, y, creator, participant)})
	return body
}

// answered applies the board's reply: the event leaves the unanswered ones.
func (t *BoardsTransport) answered(flight []*sentEvent, a acked, wait *[]waiting, gate *sendGate, st *boardsStat, rtt time.Duration, asks int) ([]*sentEvent, int, time.Duration) {
	i := 0
	for i < len(flight) && flight[i].id != a.id {
		i++
	}
	if i == len(flight) {
		return flight, asks, rtt // not a data event of this session, or not tracked any more
	}
	ev := flight[i]
	flight = append(flight[:i], flight[i+1:]...)
	if !a.reply.failed {
		if r := time.Since(ev.at); rtt == 0 {
			rtt = r
		} else {
			rtt = (7*rtt + r) / 8
		}
		st.answered++
		return flight, asksYes, rtt
	}
	t.rejected(wait, ev, gate, st, a.reply)
	return flight, asks, rtt
}

// rejected disposes of an event the board did not take: a rate-limited one
// goes out again, ahead of the rest, once the gate's pause is over.
func (t *BoardsTransport) rejected(wait *[]waiting, ev *sentEvent, gate *sendGate, st *boardsStat, r boardsReply) {
	st.refused++
	if r.limited && ev.tries < boardsResends {
		gate.pause(boardsLimitWait << ev.tries)
		*wait = append([]waiting{{pkt: ev.pkt, tries: ev.tries + 1}}, *wait...)
		st.again++
		return
	}
	st.lost++
	if utils.Throttled("boards.refused.data", time.Second) {
		utils.Debugf("[BOARDS] a packet is lost: the board refused its event (try %d of %d): code %d %s %s",
			ev.tries+1, boardsResends+1, r.code, r.security, r.detail)
	}
}

// overdue sends again the data events the board has not answered in time,
// as long as it answers at all.
func (t *BoardsTransport) overdue(flight []*sentEvent, wait *[]waiting, st *boardsStat, asks int, rtt time.Duration) ([]*sentEvent, int) {
	if asks != asksYes {
		return flight, asks
	}
	now, late := time.Now(), max(boardsAckLate, 4*rtt)
	for len(flight) > 0 && now.Sub(flight[0].at) >= late {
		ev := flight[0]
		flight = flight[1:]
		if ev.tries < boardsResends {
			*wait = append([]waiting{{pkt: ev.pkt, tries: ev.tries + 1}}, *wait...)
			st.again++
		} else {
			st.lost++
			if utils.Throttled("boards.unanswered", time.Second) {
				utils.Debugf("[BOARDS] a packet is lost: the board did not answer its event in %v (%d tries)", late.Round(time.Millisecond/10), ev.tries+1)
			}
		}
	}
	return flight, asks
}

// line is the writer's periodic debug line: what went out, what the board
// did with it, and what came in.
func (t *BoardsTransport) line(st *boardsStat, since time.Duration, flight []*sentEvent, wait []waiting, rtt time.Duration, asks int) {
	rx, rxBytes := t.rxEvents.Swap(0), t.rxBytes.Swap(0)
	dropped, dropEvents := t.dropCount.Swap(0), t.dropEvN.Swap(0)
	utils.Debugf("[BOARDS] %.0fs: sent %d events, %.0f KB/s (rate %.0f/s, %.0f KB/s; %s); answered %d in %v; "+
		"again %d, refused %d, lost %d; %d queued, %d unanswered; received %d events, %.0f KB/s; dropped %d objects in %d events",
		since.Seconds(), st.sent, float64(st.bytes)/since.Seconds()/1e3, boardsRate, boardsBPS/1e3, map[bool]string{true: "values in drops", false: "no values in drops"}[boardsDropValues],
		st.answered, (rtt + time.Millisecond/2).Round(time.Millisecond), st.again, st.refused, st.lost, len(wait), len(flight),
		rx, float64(rxBytes)/since.Seconds()/1e3, dropped, dropEvents)
	*st = boardsStat{}
}

// dropObjects отправляет drop-objects для удаления объектов с доски.
func (t *BoardsTransport) dropObjects(sess *boardsSession, objects []map[string]interface{}) {
	for len(objects) > 0 {
		n := min(len(objects), boardsDropChunk)
		t.dropChunk(sess, objects[:n])
		objects = objects[n:]
	}
}

// dropChunk deletes objects, at most boardsDropChunk, in one event; see
// dropEntries for what it says about each.
func (t *BoardsTransport) dropChunk(sess *boardsSession, objects []map[string]interface{}) {
	obj := map[string]interface{}{
		"action": "drop-objects",
		"data": map[string]interface{}{
			"objects": dropEntries(objects),
		},
		"participant": *sess.participant.Load(),
	}
	id, err := sess.writeEvent("dashboard", obj)
	if err != nil {
		utils.Debugf("[BOARDS] drop-objects: %v", err)
		return
	}
	sess.watch(id, "drop-objects")
	t.dropCount.Add(uint64(len(objects)))
	t.dropEvN.Add(1)
	utils.Debugf("[BOARDS] dropped %d objects", len(objects))
}

// dropEntries is what one drop-objects says about the objects it deletes:
// as they came, or without their values (boardsDropValues) - the text has
// been handed over and is on the board again on its way back.
func dropEntries(objects []map[string]interface{}) []map[string]interface{} {
	out := make([]map[string]interface{}, 0, len(objects))
	for _, o := range objects {
		if boardsDropValues {
			out = append(out, o)
			continue
		}
		e := make(map[string]interface{}, len(o))
		for k, v := range o {
			if attrs, ok := v.(map[string]interface{}); ok && k == "_attributes_" {
				e[k] = withoutValue(attrs)
				continue
			}
			e[k] = v
		}
		out = append(out, e)
	}
	return out
}

func withoutValue(attrs map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(attrs))
	for k, v := range attrs {
		if k != "value" {
			out[k] = v
		}
	}
	return out
}

// ---- keepalive ----

func (t *BoardsTransport) keepAliveLoop(sess *boardsSession, stop chan struct{}) {
	tick := time.NewTicker(boardsPingInterval)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.done:
			return
		case <-tick.C:
			obj := map[string]interface{}{
				"action":      "heartbeat",
				"data":        map[string]interface{}{},
				"participant": *sess.participant.Load(),
			}
			id, err := sess.writeEvent("dashboard", obj)
			if err != nil {
				utils.Debugf("[BOARDS] heartbeat: %v", err)
				return
			}
			sess.watch(id, "heartbeat")
		}
	}
}

// ---- приём ----

func (t *BoardsTransport) handleMessage(sess *boardsSession, raw []byte) {
	if len(raw) == 1 && raw[0] == '2' {
		utils.Debugf("[BOARDS] ping -> pong")
		_ = sess.writeRaw("3")
		return
	}
	if len(raw) == 1 && raw[0] == '3' {
		return
	}

	if bytes.HasPrefix(raw, []byte("43")) {
		t.handleAck(sess, raw)
		t.handle431(sess, raw)
		return
	}
	if !bytes.HasPrefix(raw, []byte("42[")) {
		return
	}
	idx := bytes.IndexByte(raw, '[')
	if idx < 0 {
		return
	}
	var arr []json.RawMessage
	if err := json.Unmarshal(raw[idx:], &arr); err != nil {
		return
	}
	if len(arr) < 2 {
		return
	}

	var envelope struct {
		Action      string          `json:"action"`
		Data        json.RawMessage `json:"data"`
		Participant string          `json:"participant"`
	}
	if err := json.Unmarshal(arr[1], &envelope); err != nil {
		return
	}

	switch envelope.Action {
	case "participant-connected":
		t.handleParticipantConnected(sess, envelope.Data)
	case "server-modify-objects", "modify-objects":
		t.handleServerModifyObjects(sess, envelope.Data, envelope.Action)
	}
}

func (t *BoardsTransport) handleParticipantConnected(sess *boardsSession, raw json.RawMessage) {
	var d struct {
		Participant struct {
			Hash    string `json:"hash"`
			Session string `json:"session"`
			Name    string `json:"name"`
		} `json:"participant"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return
	}
	utils.Debugf("[BOARDS] participant-connected: name=%q hash=%s session=%s",
		d.Participant.Name, shortStr(d.Participant.Hash, 8), shortStr(d.Participant.Session, 8))

	if d.Participant.Session != "" && sess.Info.session == "" {
		sess.Info.session = d.Participant.Session
	}

	if d.Participant.Name == sess.Info.name && d.Participant.Hash != "" {
		h := d.Participant.Hash
		sess.creatorHash.Store(&h)
		utils.Debugf("[BOARDS] creatorHash from participant-connected: %s", shortStr(h, 8))
	}
}

func (t *BoardsTransport) handleServerModifyObjects(sess *boardsSession, raw json.RawMessage, action string) {
	payloads, toDelete := ModifyObjectsPayloads(raw, *sess.participant.Load(), sess.Info.userHash, sess.Info.name)

	t.rxEvents.Add(1)
	t.rxBytes.Add(uint64(len(raw)))
	for _, decoded := range payloads {
		utils.Debugf("[BOARDS<-] %s pktlen=%d", action, len(decoded))
		t.RecordReceive(len(decoded))
		t.onDataMu.RLock()
		cb := t.onData
		t.onDataMu.RUnlock()
		if cb != nil {
			cb(decoded)
		}
	}

	if len(toDelete) > 0 {
		t.dropLater(sess, toDelete)
	}
}

// boardsDropDelay is how long the objects handed over stay on the board
// before a drop-objects deletes them, and boardsDropGap how long between
// two drop-objects when more than one is due.
const (
	boardsDropDelay = 250 * time.Millisecond
	boardsDropGap   = 100 * time.Millisecond
)

// dropLater deletes the objects the board just handed over: they collect
// until dropFlush fires, then go out boardsDropChunk at a time. The board
// closes the connection of a participant that sends it a frame of about a
// megabyte, and at 750 KB a second a second of objects is just that.
func (t *BoardsTransport) dropLater(sess *boardsSession, objects []map[string]interface{}) {
	sess.dropMu.Lock()
	defer sess.dropMu.Unlock()
	sess.drops = append(sess.drops, objects...)
	if sess.dropFlush == nil {
		t.dropSoon(sess, boardsDropDelay)
	}
}

// dropSoon sends what is due in d. The caller holds sess.dropMu.
func (t *BoardsTransport) dropSoon(sess *boardsSession, d time.Duration) {
	sess.dropFlush = time.AfterFunc(d, func() {
		sess.dropMu.Lock()
		chunk := takeDropChunk(&sess.drops)
		if len(sess.drops) > 0 {
			t.dropSoon(sess, boardsDropGap)
		} else {
			sess.dropFlush = nil
		}
		sess.dropMu.Unlock()
		t.dropObjects(sess, chunk)
	})
}

// takeDropChunk takes from the front of pending the objects of one
// drop-objects: at most boardsDropChunk, holding at most boardsDropBytes of
// value (an object always goes whole, so one may be over).
func takeDropChunk(pending *[]map[string]interface{}) []map[string]interface{} {
	var size int
	n := 0
	for n < len(*pending) && n < boardsDropChunk && (n == 0 || size <= boardsDropBytes) {
		size += objectValueSize((*pending)[n])
		n++
	}
	chunk := (*pending)[:n]
	*pending = (*pending)[n:]
	return chunk
}

func objectValueSize(o map[string]interface{}) int {
	attrs, _ := o["_attributes_"].(map[string]interface{})
	v, _ := attrs["value"].(string)
	return len(v)
}

// ModifyObjectsPayloads reads a (server-)modify-objects event: the packets
// carried by objects that are not our own echo (decoded, in order), and the
// drop-objects entries that delete exactly those objects from the board.
// Pure, and exported so the JS port can be compared with it.
func ModifyObjectsPayloads(raw json.RawMessage, myPart, myUser, myName string) (payloads [][]byte, toDelete []map[string]interface{}) {
	var d struct {
		Dashboard string `json:"dashboard"`
		Name      string `json:"name"`
		Session   string `json:"session"`
		Objects   []struct {
			Attributes map[string]interface{}   `json:"_attributes_"`
			Hash       string                   `json:"hash"`
			Geometry   []map[string]interface{} `json:"mxGeometry"`
		} `json:"objects"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil, nil
	}
	for _, o := range d.Objects {
		val, _ := o.Attributes["value"].(string)
		if val == "" {
			continue
		}
		creator, _ := o.Attributes["creatorHash"].(string)

		if creator != "" && (creator == myPart || creator == myUser) {
			continue // own echo
		}
		if d.Name != "" && d.Name == myName {
			continue // own echo
		}

		decoded, err := base64.StdEncoding.DecodeString(val)
		if err != nil || len(decoded) == 0 {
			continue
		}
		payloads = append(payloads, decoded)

		// Собираем объект для удаления
		toDelete = append(toDelete, map[string]interface{}{
			"_attributes_": o.Attributes,
			"mxGeometry":   o.Geometry,
			"hash":         o.Hash,
		})
	}
	return payloads, toDelete
}

// handleAck reads the board's answer to one of our events: "43<id>[reply]".
// The reply is what the web client gets as the emit's acknowledgement.
func (t *BoardsTransport) handleAck(sess *boardsSession, raw []byte) {
	i := 2
	for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
		i++
	}
	id, err := strconv.ParseInt(string(raw[2:i]), 10, 64)
	if err != nil || i >= len(raw) || raw[i] != '[' {
		return
	}
	var arr []json.RawMessage
	if json.Unmarshal(raw[i:], &arr) != nil || len(arr) == 0 {
		return
	}
	var r struct {
		Error *struct {
			Code         int    `json:"code"`
			SecurityCode string `json:"securityCode"`
			Description  string `json:"description"`
		} `json:"error"`
	}
	reply := boardsReply{}
	// An answer that is not an object, or not JSON, carried no error.
	if bytes.TrimSpace(arr[0])[0] == '{' && json.Unmarshal(arr[0], &r) == nil && r.Error != nil {
		reply = boardsReply{failed: true, code: r.Error.Code, security: r.Error.SecurityCode, detail: r.Error.Description}
		reply.limited = r.Error.SecurityCode == "RATE_LIMITED"
	}
	sess.answer(id, reply)
}

func (t *BoardsTransport) handle431(sess *boardsSession, raw []byte) {
	idx := bytes.IndexByte(raw, '[')
	if idx < 0 {
		return
	}
	body := raw[idx:]
	if !bytes.Contains(body, []byte(`"dashboard_link"`)) &&
		!bytes.Contains(body, []byte(`"participantHash"`)) &&
		!bytes.Contains(body, []byte(`"creatorHash"`)) {
		return
	}
	var arr []json.RawMessage
	if err := json.Unmarshal(body, &arr); err != nil {
		return
	}
	if len(arr) == 0 {
		return
	}
	var snap struct {
		Participant struct {
			Hash            string `json:"hash"`
			Session         string `json:"session"`
			ParticipantHash string `json:"participantHash"`
			CreatorHash     string `json:"creatorHash"`
			DashboardLink   struct {
				Session   string `json:"session"`
				Dashboard string `json:"dashboard"`
			} `json:"dashboard_link"`
		} `json:"participant"`
	}
	if err := json.Unmarshal(arr[0], &snap); err != nil {
		return
	}

	if snap.Participant.Session != "" && sess.Info.session == "" {
		sess.Info.session = snap.Participant.Session
	}
	if snap.Participant.DashboardLink.Session != "" && sess.Info.session == "" {
		sess.Info.session = snap.Participant.DashboardLink.Session
	}
	if snap.Participant.DashboardLink.Dashboard != "" && sess.Info.dashboard == "" {
		sess.Info.dashboard = snap.Participant.DashboardLink.Dashboard
		sess.Info.currentSlide = sess.Info.dashboard
		utils.Debugf("[BOARDS] dashboard from 431: %s", shortStr(sess.Info.dashboard, 8))
	}

	if snap.Participant.CreatorHash != "" {
		ch := snap.Participant.CreatorHash
		sess.creatorHash.Store(&ch)
		utils.Debugf("[BOARDS] creatorHash from 431: %s", shortStr(ch, 8))
	}
	if snap.Participant.ParticipantHash != "" {
		ch := snap.Participant.ParticipantHash
		sess.creatorHash.Store(&ch)
		utils.Debugf("[BOARDS] creatorHash from 431/participantHash: %s", shortStr(ch, 8))
	}
}

// jar returns the transport's shared cookie jar (never nil).
func (t *BoardsTransport) jar() *cookiejar.Jar {
	t.jarMu.RLock()
	jar := t.cookieJar
	t.jarMu.RUnlock()
	if jar == nil {
		jar, _ = cookiejar.New(nil)
		t.jarMu.Lock()
		t.cookieJar = jar
		t.jarMu.Unlock()
	}
	return jar
}

// ---- CookieExchanger ----

// FetchCookies returns a snapshot of the transport's current cookie jar as
// name -> value for boards.yandex.ru.
func (t *BoardsTransport) FetchCookies() (map[string]string, error) {
	u, err := url.Parse("https://" + boardsBase + "/")
	if err != nil {
		return nil, err
	}
	out := make(map[string]string)
	for _, c := range t.jar().Cookies(u) {
		out[c.Name] = c.Value
	}
	return out, nil
}

// ApplyCookies replaces the transport's cookie jar and forces the current WS
// session to reconnect.
func (t *BoardsTransport) ApplyCookies(values map[string]string) error {
	if len(values) == 0 {
		return nil
	}
	jar, _ := cookiejar.New(nil)
	hostCookies := make([]*http.Cookie, 0, len(values))
	yaCookies := make([]*http.Cookie, 0, len(values))
	for k, v := range values {
		hostCookies = append(hostCookies, &http.Cookie{Name: k, Value: v, Path: "/"})
		yaCookies = append(yaCookies, &http.Cookie{Name: k, Value: v, Domain: ".yandex.ru", Path: "/"})
	}
	if u, err := url.Parse(boardsOrigin + "/"); err == nil {
		jar.SetCookies(u, hostCookies)
	}
	if yu, err := url.Parse("https://yandex.ru/"); err == nil {
		jar.SetCookies(yu, yaCookies)
	}

	t.jarMu.Lock()
	t.cookieJar = jar
	t.jarMu.Unlock()

	utils.Debugf("[BOARDS] applied %d cookies, forcing reconnect", len(hostCookies))

	if s := t.session.Load(); s != nil && s.Conn != nil {
		_ = s.Conn.Close()
	}
	return nil
}

// network is the network this carrier dials through (TransportConfig.Network).
func (t *BoardsTransport) network() string {
	if t.BaseTransport == nil {
		return ""
	}
	return t.GetConfig().Network
}
