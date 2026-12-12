package yandex

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

type VolgaConfig struct {
	MaxIdleConnsPerHost int
	MaxIdleConns        int
	IdleConnTimeout     time.Duration
	RelayTimeout        time.Duration

	WorkerCount int
	QueueSize   int

	BatchSize     int
	BatchTimeout  time.Duration
	BatchMaxBytes int

	MaxPayloadBytes int
	MinPayloadBytes int

	ReconnectMinDelay   time.Duration
	ReconnectMaxDelay   time.Duration
	ReconnectMultiplier float64

	WSHandshakeTimeout time.Duration
	WSReadTimeout      time.Duration
	KeepAliveInterval  time.Duration
	// MaxSessionAge rotates the WebSocket (and its authorization) even
	// while it looks healthy; 0 disables rotation.
	MaxSessionAge time.Duration

	// WebSocket buffers. Large ones help a server; a phone's VPN process
	// (iOS caps it at 50 MB) cannot afford them.
	WSReadBufferSize  int
	WSWriteBufferSize int
	// Network the relay and listener dial through (TransportConfig.Network).
	Network string
}

func DefaultVolgaConfig() VolgaConfig {
	return VolgaConfig{
		MaxIdleConnsPerHost: 2000,
		MaxIdleConns:        4000,
		IdleConnTimeout:     90 * time.Second,
		RelayTimeout:        30 * time.Second,

		WorkerCount: 2000,
		QueueSize:   1000000,

		BatchSize:     20,
		BatchTimeout:  2 * time.Millisecond,
		BatchMaxBytes: 4 * 1024 * 1024,

		MaxPayloadBytes: 5_000_000,
		MinPayloadBytes: 200,

		ReconnectMinDelay:   500 * time.Millisecond,
		ReconnectMaxDelay:   30 * time.Second,
		ReconnectMultiplier: 1.5,

		WSHandshakeTimeout: 10 * time.Second,
		WSReadTimeout:      60 * time.Second,
		KeepAliveInterval:  10 * time.Second,
		MaxSessionAge:      30 * time.Minute,

		WSReadBufferSize:  4 << 20,
		WSWriteBufferSize: 4 << 20,
	}
}

// SlimVolgaConfig is the memory-constrained profile for phones, above all
// the iOS Network Extension (50 MB for the whole process): a small relay
// worker pool and queue, smaller batches and WebSocket buffers. The wire
// format is the same, so it talks to a node on the default profile.
func SlimVolgaConfig() VolgaConfig {
	c := DefaultVolgaConfig()
	c.MaxIdleConnsPerHost = 8
	c.MaxIdleConns = 16
	c.WorkerCount = 4
	c.QueueSize = 4096
	c.BatchMaxBytes = 256 * 1024
	c.WSReadBufferSize = 128 << 10
	c.WSWriteBufferSize = 128 << 10
	return c
}

const volgaUserAgent = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:153.0) Gecko/20100101 Firefox/153.0"

var reClientConfig = regexp.MustCompile(`<script[^>]*id="client-config"[^>]*>(.*?)</script>`)

var (
	b64BufPool = sync.Pool{
		// base64Encode grows a buffer for a bigger batch; a 16 MiB default
		// kept that much per pooled buffer alive for every small packet.
		New: func() interface{} { return make([]byte, 0, 256*1024) },
	}
	jsonBufPool = sync.Pool{
		New: func() interface{} { return bytes.NewBuffer(make([]byte, 0, 128*1024)) },
	}
	blobBufPool = sync.Pool{
		New: func() interface{} { return bytes.NewBuffer(make([]byte, 0, 64*1024)) },
	}
)

func base64Encode(data []byte) string {
	buf := b64BufPool.Get().([]byte)
	need := base64.StdEncoding.EncodedLen(len(data))
	if cap(buf) < need {
		buf = make([]byte, need)
	} else {
		buf = buf[:need]
	}
	base64.StdEncoding.Encode(buf, data)
	out := string(buf)
	b64BufPool.Put(buf[:0])
	return out
}

type VolgaStats struct {
	PacketsSent atomic.Uint64
	PacketsRecv atomic.Uint64
	// User packets only (not the 1-byte keepalives): what the stall
	// detector compares.
	DataPacketsQueued atomic.Uint64
	DataPacketsRecv   atomic.Uint64
	BytesSent         atomic.Uint64
	BytesReceived     atomic.Uint64
	HTTPReqsSent      atomic.Uint64
	HTTPReqsFailed    atomic.Uint64
	WSReconnects      atomic.Uint64
	QueueDrops        atomic.Uint64
	WorkerBusy        atomic.Int64
	BatchesSent       atomic.Uint64
	PacketsBatched    atomic.Uint64
}

type volgaAuth struct {
	Session     *http.Client
	AccessToken string
	Token       string
	RequestPath string
	ResourceURL string
	DocID       string
	UserID      int
	UserIDStr   string
	Sign        string
	TS          string
	SessionID   string
	// Action is editorParams.action: "edit" when this session may write to
	// the document, which both peers need.
	Action  string
	Cookies []*http.Cookie
}

func authorizeWithJar(docURL string, jar http.CookieJar) (*volgaAuth, error) {
	utils.Debugf("[VOLGA] authorize(%s)", docURL)

	if jar == nil {
		jar, _ = cookiejar.New(nil)
	}
	session := &http.Client{
		Jar: jar,
		Transport: &http.Transport{
			DialContext:         dialIPv4First,
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 100,
			IdleConnTimeout:     90 * time.Second,
		},
		Timeout: 30 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	var finalBody []byte
	var finalURL string
	currentURL := docURL

	for i := 0; i < 15; i++ {
		req, _ := http.NewRequest("GET", currentURL, nil)
		req.Header.Set("User-Agent", volgaUserAgent)
		req.Header.Set("Accept-Language", "ru-RU,ru;q=0.9")
		req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
		if i > 0 {
			req.Header.Set("Referer", docURL)
		}

		resp, err := session.Do(req)
		if err != nil {
			return nil, fmt.Errorf("GET %s: %w", currentURL, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		utils.Debugf("[VOLGA] GET %s -> %d (%d bytes)", currentURL, resp.StatusCode, len(body))

		if resp.StatusCode == 200 {
			finalBody = body
			finalURL = currentURL
			break
		}

		if resp.StatusCode >= 300 && resp.StatusCode < 400 {
			loc := resp.Header.Get("Location")
			if loc == "" {
				return nil, fmt.Errorf("redirect without Location from %s", currentURL)
			}

			// Second-tier captcha (SmartCaptcha): cannot be solved with PoW.
			if strings.Contains(loc, "showcaptcha") && !strings.Contains(loc, "showcaptchafast") {
				utils.Debugf("[VOLGA] SmartCaptcha detected, external solver required")
				return nil, authRedirectError(ErrCaptchaRequired, currentURL, loc)
			}

			if strings.Contains(loc, "passport.yandex") {
				return nil, authRedirectError(ErrLoginRequired, currentURL, loc)
			}

			if strings.Contains(loc, "showcaptchafast") {
				utils.Debugf("[VOLGA] captcha required, solving...")
				if _, cerr := solveCaptcha(docURL, jar, volgaUserAgent); cerr != nil {
					return nil, fmt.Errorf("captcha solve: %w", cerr)
				}
				utils.Debugf("[VOLGA] captcha solved, retrying from %s", docURL)
				currentURL = docURL
				continue
			}

			if strings.HasPrefix(loc, "/") {
				u, _ := url.Parse(currentURL)
				loc = u.Scheme + "://" + u.Host + loc
			}
			currentURL = loc
			continue
		}

		return nil, fmt.Errorf("unexpected status %d at %s", resp.StatusCode, currentURL)
	}

	if finalBody == nil {
		return nil, fmt.Errorf("too many redirects from %s", docURL)
	}

	utils.Debugf("[VOLGA] final URL: %s", finalURL)

	m := reClientConfig.FindSubmatch(finalBody)
	if len(m) < 2 {
		preview := string(finalBody)
		if len(preview) > 3000 {
			preview = preview[:3000]
		}
		utils.Debugf("[VOLGA] HTML preview: %s", preview)
		return nil, fmt.Errorf("client-config not found in %s", finalURL)
	}

	var cfg map[string]interface{}
	dec := json.NewDecoder(bytes.NewReader(m[1]))
	dec.UseNumber()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse client-config: %w", err)
	}

	utils.Debugf("[VOLGA] client-config keys: %v", mapKeys(cfg))

	office, _ := cfg["officeActionData"].(map[string]interface{})
	editor, _ := cfg["editorParams"].(map[string]interface{})

	if office == nil {
		return nil, fmt.Errorf("officeActionData missing (keys: %v)", mapKeys(cfg))
	}

	utils.Debugf("[VOLGA] office keys: %v", mapKeys(office))

	// Since late October 2026 Yandex may send the editor's session in
	// officeActionData.editor_config (an object, or the same as JSON text)
	// instead of at the top level: take it from there when it is missing.
	if nested := nestedConfig(office["editor_config"]); nested != nil {
		for _, k := range []string{"action_url", "access_token", "access_token_ttl", "resource_url"} {
			if _, ok := office[k]; !ok {
				if v, ok := nested[k]; ok {
					office[k] = v
				}
			}
		}
	}

	actionURL := getStr(office, "action_url")
	accessToken := getStr(office, "access_token")
	ttl := office["access_token_ttl"]

	utils.Debugf("[VOLGA] action_url: %s", actionURL)
	utils.Debugf("[VOLGA] access_token: %d bytes", len(accessToken))
	utils.Debugf("[VOLGA] access_token_ttl: %v (%T)", ttl, ttl)

	a := &volgaAuth{
		Session:     session,
		AccessToken: accessToken,
		ResourceURL: getStr(office, "resource_url"),
		DocID:       getStr(editor, "idDoc"),
		Action:      getStr(editor, "action"),
	}

	if actionURL == "" {
		logEditorShape(office)
		// Yandex opened the document but not in its editor: say why it
		// thinks so (access by link, the visitor's rights), not just which
		// keys came, so "view only" and "signed out" can be told apart.
		return nil, fmt.Errorf("action_url missing: office_access_state=%v rights=%v is_owner=%v editor action=%q (keys: %v; editor_config keys: %v)",
			office["office_access_state"], office["rights"], office["is_owner"], getStr(editor, "action"), mapKeys(office),
			mapKeys(nestedConfig(office["editor_config"])))
	}
	if a.AccessToken == "" {
		return nil, fmt.Errorf("access_token missing")
	}

	ttlStr := formatTTL(ttl)
	utils.Debugf("[VOLGA] ttl formatted: %q", ttlStr)

	form := url.Values{}
	form.Set("access_token", a.AccessToken)
	form.Set("access_token_ttl", ttlStr)
	body := form.Encode()

	utils.Debugf("[VOLGA] POST %s (body %d bytes)", actionURL, len(body))

	req2, _ := http.NewRequest("POST", actionURL, strings.NewReader(body))
	req2.Header.Set("User-Agent", volgaUserAgent)
	req2.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req2.Header.Set("Origin", "https://disk.yandex.ru")
	req2.Header.Set("Referer", finalURL)
	req2.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	req2.Header.Set("Accept-Language", "ru-RU,ru;q=0.9")
	req2.Header.Set("Upgrade-Insecure-Requests", "1")
	req2.Header.Set("Sec-Fetch-Dest", "iframe")
	req2.Header.Set("Sec-Fetch-Mode", "navigate")
	req2.Header.Set("Sec-Fetch-Site", "cross-site")

	resp2, err := session.Do(req2)
	if err != nil {
		return nil, fmt.Errorf("POST auth/initial: %w", err)
	}
	resp2.Body.Close()

	utils.Debugf("[VOLGA] auth/initial -> %d", resp2.StatusCode)

	if resp2.StatusCode != 302 {
		return nil, fmt.Errorf("auth/initial status %d (expected 302)", resp2.StatusCode)
	}

	location := resp2.Header.Get("Location")
	if location == "" {
		return nil, fmt.Errorf("auth/initial no Location")
	}

	utils.Debugf("[VOLGA] Location: %s", location[:minInt(len(location), 300)])

	if strings.Contains(location, "/document/error/") {
		return nil, fmt.Errorf("auth/initial returned /document/error/ — check access_token_ttl and Referer")
	}

	locParsed, err := url.Parse(location)
	if err != nil {
		return nil, fmt.Errorf("parse Location: %w", err)
	}
	qs := locParsed.Query()

	a.Token = qs.Get("token")
	a.RequestPath = qs.Get("request-path")

	jsonStr := qs.Get("json")
	if jsonStr == "" {
		return nil, fmt.Errorf("no json in Location (token=%v rp=%v)",
			a.Token != "", a.RequestPath != "")
	}

	var jsonData map[string]interface{}
	dec2 := json.NewDecoder(strings.NewReader(jsonStr))
	dec2.UseNumber()
	if err := dec2.Decode(&jsonData); err != nil {
		return nil, fmt.Errorf("parse Location json: %w", err)
	}

	a.SessionID = getStr(jsonData, "sessionId")
	a.UserID = int(getFloat(jsonData, "userId"))

	if xiva, ok := jsonData["xiva"].(map[string]interface{}); ok {
		a.Sign = getStr(xiva, "sign")
		a.TS = getStr(xiva, "ts")
		a.UserIDStr = getStr(xiva, "user")
	}

	req3, _ := http.NewRequest("GET", location, nil)
	req3.Header.Set("User-Agent", volgaUserAgent)
	req3.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	req3.Header.Set("Referer", actionURL)
	resp3, err := session.Do(req3)
	if err != nil {
		return nil, fmt.Errorf("GET Location: %w", err)
	}
	io.Copy(io.Discard, resp3.Body)
	resp3.Body.Close()

	a.Cookies = jar.Cookies(locParsed)

	if a.Token == "" || a.RequestPath == "" || a.UserIDStr == "" || a.Sign == "" {
		return nil, fmt.Errorf("incomplete auth: token=%v rp=%v user=%v sign=%v",
			a.Token != "", a.RequestPath != "", a.UserIDStr != "", a.Sign != "")
	}

	utils.Debugf("[VOLGA] auth OK: user=%d(%s) rp=%s sign=%s ts=%s",
		a.UserID, a.UserIDStr, a.RequestPath, a.Sign, a.TS)
	return a, nil
}

// VolgaDocument is what CheckVolgaDocument learned about a document.
type VolgaDocument struct {
	DocID    string
	Editable bool
}

// CheckVolgaDocument runs the transport's own authorization against docURL
// without joining the document, to tell whether the vyandex transport can
// use it: the page must be the Volga editor and, for an anonymous visitor
// (jar nil or empty), editable by anyone with the link. The first-tier PoW
// captcha is solved like on a real connect; a SmartCaptcha or login wall
// comes back as ErrCaptchaRequired / ErrLoginRequired.
func CheckVolgaDocument(docURL string, jar http.CookieJar) (VolgaDocument, error) {
	a, err := authorizeWithJar(docURL, jar)
	if err != nil {
		return VolgaDocument{}, err
	}
	// Older pages leave the action out; they only reach this point when
	// the editor opened, so treat a missing one as editable.
	return VolgaDocument{DocID: a.DocID, Editable: a.Action == "" || a.Action == "edit"}, nil
}

// logEditorShape says, once in a while, which editor Yandex opened the
// document in when it is not the one this transport speaks to, and the
// shape of its config: names and kinds only, never the token or links.
func logEditorShape(office map[string]interface{}) {
	nested := nestedConfig(office["editor_config"])
	if nested == nil || !utils.Throttled("volga.editorshape", time.Minute) {
		return
	}
	ec := nestedConfig(nested["editorConfig"])
	doc := nestedConfig(nested["document"])
	utils.Infof("[VOLGA] editor %v: type=%v documentType=%v; editorConfig keys %v (mode=%v, coEditing=%v); document keys %v (fileType=%v)",
		office["office_online_editor_type"], nested["type"], nested["documentType"], mapKeys(ec), ec["mode"], ec["coEditing"],
		mapKeys(doc), doc["fileType"])
}

// nestedConfig is a config object Yandex sends either as an object or as
// its JSON text; nil when it is neither.
func nestedConfig(v interface{}) map[string]interface{} {
	switch c := v.(type) {
	case map[string]interface{}:
		return c
	case string:
		var m map[string]interface{}
		dec := json.NewDecoder(strings.NewReader(c))
		dec.UseNumber()
		if dec.Decode(&m) == nil {
			return m
		}
	}
	return nil
}

func getStr(m map[string]interface{}, key string) string {
	if m == nil {
		return ""
	}
	switch v := m[key].(type) {
	case string:
		return v
	case json.Number:
		return v.String()
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case int64:
		return strconv.FormatInt(v, 10)
	case int:
		return strconv.Itoa(v)
	}
	return ""
}

func getFloat(m map[string]interface{}, key string) float64 {
	if m == nil {
		return 0
	}
	switch v := m[key].(type) {
	case float64:
		return v
	case json.Number:
		f, _ := v.Float64()
		return f
	case int64:
		return float64(v)
	case int:
		return float64(v)
	case string:
		f, _ := strconv.ParseFloat(v, 64)
		return f
	}
	return 0
}

func formatTTL(v interface{}) string {
	switch x := v.(type) {
	case json.Number:
		return x.String()
	case float64:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case string:
		return x
	case nil:
		return "0"
	default:
		return fmt.Sprintf("%v", x)
	}
}

func mapKeys(m map[string]interface{}) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

type relayClient struct {
	// auth is shared with the WebSocket listener, which publishes a fresh
	// authorization on every reconnect; each request reads the current one.
	auth   *atomic.Pointer[volgaAuth]
	config VolgaConfig
	stats  *VolgaStats

	httpClient *http.Client
	workers    int
	queue      chan []byte
	batchQueue chan []byte
	wg         sync.WaitGroup
	ctx        context.Context
	cancel     context.CancelFunc

	bundleID atomic.Uint64
	seq      atomic.Uint64
	localID  atomic.Uint64

	mu       sync.Mutex
	frontier string

	// stopMu orders Send against Stop: Stop closes the queues, and a send
	// on a closed channel panics even inside a select with a default.
	// Manager.Stop stops every transport again after Session.Stop did, so
	// Stop must also be safe to call twice.
	stopMu   sync.RWMutex
	stopped  bool
	stopOnce sync.Once

	// onAuthRejected asks for a fresh authorization. The relay calls it
	// once per authorization the server turns down (rejected remembers
	// which), then holds the batch until the new one is published, at most
	// authWait, and sends it again. Set before Start.
	onAuthRejected func()
	rejected       atomic.Pointer[volgaAuth]
	authWait       time.Duration
}

// errAuthRejected is a relay request the server refused for its
// authorization: the Volga token expires after a while (#64, #109).
var errAuthRejected = errors.New("relay: authorization rejected")

func newRelayClient(auth *atomic.Pointer[volgaAuth], cfg VolgaConfig, stats *VolgaStats) *relayClient {
	tr := &http.Transport{
		DialContext:         dialIPv4FirstOn(cfg.Network),
		MaxIdleConns:        cfg.MaxIdleConns,
		MaxIdleConnsPerHost: cfg.MaxIdleConnsPerHost,
		IdleConnTimeout:     cfg.IdleConnTimeout,
		DisableCompression:  true,
		ForceAttemptHTTP2:   true,
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &relayClient{
		auth:   auth,
		config: cfg,
		stats:  stats,
		httpClient: &http.Client{
			Transport: tr,
			Timeout:   cfg.RelayTimeout,
		},
		workers:    cfg.WorkerCount,
		queue:      make(chan []byte, cfg.QueueSize),
		batchQueue: make(chan []byte, cfg.QueueSize),
		ctx:        ctx,
		cancel:     cancel,
	}
}

func (r *relayClient) Start() {
	for i := 0; i < r.workers; i++ {
		r.wg.Add(1)
		go r.worker(i)
	}
	utils.Debugf("[VOLGA] relay pool started: %d workers, batch=%d timeout=%v",
		r.workers, r.config.BatchSize, r.config.BatchTimeout)
}

func (r *relayClient) Stop() {
	r.stopOnce.Do(func() {
		r.cancel()
		r.stopMu.Lock()
		r.stopped = true
		close(r.queue)
		close(r.batchQueue)
		r.stopMu.Unlock()
	})
	r.wg.Wait()
}

func (r *relayClient) Send(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	if len(data) > r.config.MaxPayloadBytes {
		return fmt.Errorf("packet too large: %d > %d", len(data), r.config.MaxPayloadBytes)
	}

	cp := make([]byte, len(data))
	copy(cp, data)

	r.stopMu.RLock()
	defer r.stopMu.RUnlock()
	if r.stopped {
		return fmt.Errorf("transport stopped")
	}
	select {
	case r.batchQueue <- cp:
		if len(cp) != 1 || cp[0] != 0 {
			r.stats.DataPacketsQueued.Add(1)
		}
		return nil
	default:
		r.stats.QueueDrops.Add(1)
		return fmt.Errorf("queue full")
	}
}

func (r *relayClient) worker(id int) {
	defer r.wg.Done()

	batch := make([][]byte, 0, r.config.BatchSize)
	totalBytes := 0
	timer := time.NewTimer(r.config.BatchTimeout)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()

	flush := func() {
		if len(batch) == 0 {
			return
		}
		r.stats.WorkerBusy.Add(1)
		err := r.deliver(batch)
		if err != nil {
			r.stats.HTTPReqsFailed.Add(1)
			utils.Debugf("[VOLGA] batch send failed: %v", err)
		} else {
			r.stats.HTTPReqsSent.Add(1)
			r.stats.BatchesSent.Add(1)
		}
		r.stats.WorkerBusy.Add(-1)
		batch = batch[:0]
		totalBytes = 0
	}

	for {
		select {
		case <-r.ctx.Done():
			flush()
			return

		case pkt, ok := <-r.batchQueue:
			if !ok {
				flush()
				return
			}
			batch = append(batch, pkt)
			totalBytes += len(pkt)

			if len(batch) >= r.config.BatchSize || totalBytes >= r.config.BatchMaxBytes {
				flush()
			} else if len(batch) == 1 {
				timer.Reset(r.config.BatchTimeout)
			}

		case <-timer.C:
			flush()
		}
	}
}

// deliver sends a batch, and once more with a fresh authorization if the
// server rejected the current one.
func (r *relayClient) deliver(batch [][]byte) error {
	auth := r.auth.Load()
	err := r.sendBatchAuth(auth, batch)
	if !errors.Is(err, errAuthRejected) {
		return err
	}
	if r.rejected.Swap(auth) != auth && r.onAuthRejected != nil {
		utils.Debugf("[VOLGA] relay authorization rejected; refreshing it")
		r.onAuthRejected()
	}
	if !r.waitForNewAuth(auth) {
		return err
	}
	return r.sendBatchAuth(r.auth.Load(), batch)
}

// waitForNewAuth waits until an authorization other than old is published.
func (r *relayClient) waitForNewAuth(old *volgaAuth) bool {
	wait := r.authWait
	if wait <= 0 {
		wait = 10 * time.Second
	}
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		if a := r.auth.Load(); a != nil && a != old {
			return true
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			return false
		case <-r.ctx.Done():
			return false
		}
	}
}

func (r *relayClient) sendBatch(batch [][]byte) error {
	return r.sendBatchAuth(r.auth.Load(), batch)
}

func (r *relayClient) sendBatchAuth(auth *volgaAuth, batch [][]byte) error {
	if auth == nil {
		return fmt.Errorf("authorization unavailable")
	}
	blob := blobBufPool.Get().(*bytes.Buffer)
	blob.Reset()

	var lenBuf [2]byte
	var totalBytes int
	for _, p := range batch {
		binary.BigEndian.PutUint16(lenBuf[:], uint16(len(p)))
		blob.Write(lenBuf[:])
		blob.Write(p)
		totalBytes += len(p)
	}

	encoded := base64Encode(blob.Bytes())
	blobBufPool.Put(blob)

	frontier := r.getFrontier()
	opID := fmt.Sprintf("1-%d.%d", auth.UserID, r.seq.Add(1))
	relayOpID := fmt.Sprintf("1-%d.%d", auth.UserID, r.seq.Add(1))

	bundle := []interface{}{
		map[string]interface{}{
			"id":         opID,
			"frontier":   frontier,
			"undoable":   true,
			"actionName": "textInsert",
			"ops":        []interface{}{[]interface{}{"it", "vyd:t/00000000000008", 0, "A"}},
			"sideEffect": false,
			"localId":    r.localID.Add(1),
		},
		map[string]interface{}{
			"id":         relayOpID,
			"frontier":   []interface{}{opID},
			"undoable":   false,
			"actionName": "setCaret",
			"ops": []interface{}{
				[]interface{}{"us", auth.UserID, []interface{}{
					[]interface{}{
						[]interface{}{"vyd:t/00000000000008", 0, -1},
						[]interface{}{"vyd:t/00000000000008", 0, -1},
					},
				}},
			},
			"sideEffect": true,
			"localId":    r.localID.Add(1),
		},
		encoded,
	}

	payload := map[string]interface{}{
		"message": map[string]interface{}{
			"bundleId": r.bundleID.Add(1),
			"bundle":   bundle,
		},
		"targetUserId": nil,
	}

	buf := jsonBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(payload); err != nil {
		jsonBufPool.Put(buf)
		return err
	}
	bodyCopy := make([]byte, buf.Len())
	copy(bodyCopy, buf.Bytes())
	jsonBufPool.Put(buf)

	urlStr := fmt.Sprintf("https://volga.yandex.ru/session/main/%s/relay", auth.RequestPath)
	req, err := http.NewRequestWithContext(r.ctx, "POST", urlStr, bytes.NewReader(bodyCopy))
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", volgaUserAgent)
	req.Header.Set("Authorization", "Bearer "+auth.Token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "https://volga.yandex.ru")
	req.Header.Set("Referer", "https://volga.yandex.ru/document/?request-path="+auth.RequestPath)
	req.Header.Set("Accept", "*/*")
	req.Header.Set("Sec-Fetch-Dest", "empty")
	req.Header.Set("Sec-Fetch-Mode", "cors")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.ContentLength = int64(len(bodyCopy))

	var cookieParts []string
	for _, c := range auth.Cookies {
		cookieParts = append(cookieParts, c.Name+"="+c.Value)
	}
	if len(cookieParts) > 0 {
		req.Header.Set("Cookie", strings.Join(cookieParts, "; "))
	}

	// The session jar belongs to the current authorization: copy the client
	// per request instead of mutating one that other workers are using.
	client := *r.httpClient
	if auth.Session != nil {
		client.Jar = auth.Session.Jar
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)

	if resp.StatusCode == http.StatusUnauthorized {
		return fmt.Errorf("%w: status %d", errAuthRejected, resp.StatusCode)
	}
	if resp.StatusCode != 204 && resp.StatusCode != 200 {
		return fmt.Errorf("status %d", resp.StatusCode)
	}

	r.stats.PacketsSent.Add(uint64(len(batch)))
	r.stats.PacketsBatched.Add(uint64(len(batch)))
	r.stats.BytesSent.Add(uint64(totalBytes))
	return nil
}

func (r *relayClient) SetFrontier(opID string) {
	r.mu.Lock()
	r.frontier = opID
	r.mu.Unlock()
}

func (r *relayClient) getFrontier() []interface{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.frontier == "" {
		return []interface{}{}
	}
	return []interface{}{r.frontier}
}

type wsListener struct {
	auth   *atomic.Pointer[volgaAuth]
	config VolgaConfig
	stats  *VolgaStats
	relay  *relayClient
	onData func([]byte)
	// authorizeFn gets a fresh authorization; every reconnect after the
	// first uses it, so a stale session cannot outlive one reconnect.
	authorizeFn func() (*volgaAuth, error)

	connMu sync.Mutex
	conn   *websocket.Conn

	ctx    context.Context
	cancel context.CancelFunc
}

func newWSListener(auth *atomic.Pointer[volgaAuth], authorizeFn func() (*volgaAuth, error),
	cfg VolgaConfig, stats *VolgaStats, relay *relayClient, onData func([]byte)) *wsListener {

	ctx, cancel := context.WithCancel(context.Background())
	return &wsListener{
		auth:        auth,
		authorizeFn: authorizeFn,
		config:      cfg,
		stats:       stats,
		relay:       relay,
		onData:      onData,
		ctx:         ctx,
		cancel:      cancel,
	}
}

func (w *wsListener) Start() {
	go w.run()
}

func (w *wsListener) Stop() {
	w.cancel()
	w.RequestReconnect()
}

// RequestReconnect drops the current WebSocket; run reconnects with a
// fresh authorization.
func (w *wsListener) RequestReconnect() {
	w.connMu.Lock()
	if w.conn != nil {
		_ = w.conn.Close()
	}
	w.connMu.Unlock()
}

// refreshAuth publishes a new authorization to the listener and the relay.
// On failure the old one stays in use.
func (w *wsListener) refreshAuth() error {
	if w.ctx != nil && w.ctx.Err() != nil {
		return w.ctx.Err()
	}
	auth, err := w.authorizeFn()
	if err != nil {
		return err
	}
	if w.ctx != nil && w.ctx.Err() != nil {
		return w.ctx.Err()
	}
	if auth == nil {
		return fmt.Errorf("authorization returned no session")
	}
	w.auth.Store(auth)
	if w.relay != nil {
		w.relay.SetFrontier("")
	}
	return nil
}

func (w *wsListener) run() {
	delay := w.config.ReconnectMinDelay
	first := true

	for {
		select {
		case <-w.ctx.Done():
			return
		default:
		}

		if !first && w.authorizeFn != nil {
			if err := w.refreshAuth(); err != nil {
				utils.Debugf("[VOLGA] authorization refresh failed; keeping the old one")
			} else {
				utils.Debugf("[VOLGA] authorization refreshed")
			}
		}
		first = false
		if w.ctx.Err() != nil {
			return
		}
		connectedAt := time.Now()
		if err := w.connect(); err != nil {
			utils.Debugf("[VOLGA] WS disconnected: %T", err)
		}
		if w.ctx.Err() != nil {
			return
		}

		w.stats.WSReconnects.Add(1)
		delay = nextReconnectDelay(delay, time.Since(connectedAt), w.config)
		utils.Debugf("[VOLGA] WS reconnect in %v", delay)
		select {
		case <-time.After(delay):
		case <-w.ctx.Done():
			return
		}

		delay = time.Duration(float64(delay) * w.config.ReconnectMultiplier)
		if delay > w.config.ReconnectMaxDelay {
			delay = w.config.ReconnectMaxDelay
		}
	}
}

// nextReconnectDelay starts over from the minimum after a session that
// stayed up, so one old failure does not slow every later reconnect.
func nextReconnectDelay(current, connectedFor time.Duration, cfg VolgaConfig) time.Duration {
	if connectedFor >= 2*cfg.WSReadTimeout {
		return cfg.ReconnectMinDelay
	}
	return current
}

func (w *wsListener) connect() error {
	auth := w.auth.Load()
	if auth == nil {
		return fmt.Errorf("authorization unavailable")
	}
	wsURL := "wss://push.yandex.ru/v2/subscribe/websocket?" +
		"service=volga" +
		"&user=" + url.QueryEscape(auth.UserIDStr) +
		"&sign=" + auth.Sign +
		"&ts=" + auth.TS +
		"&client=web" +
		"&session=" + auth.SessionID +
		"&fetch_history=" + url.QueryEscape(auth.UserIDStr+":volga:0:1") +
		"&x_request_attempt=0"

	header := http.Header{}
	header.Set("User-Agent", volgaUserAgent)
	header.Set("Origin", "https://volga.yandex.ru")

	var cookieParts []string
	for _, c := range auth.Cookies {
		cookieParts = append(cookieParts, c.Name+"="+c.Value)
	}
	header.Set("Cookie", strings.Join(cookieParts, "; "))

	dialer := websocket.Dialer{
		NetDialContext:   dialIPv4FirstOn(w.config.Network),
		HandshakeTimeout: w.config.WSHandshakeTimeout,
		ReadBufferSize:   w.config.WSReadBufferSize,
		WriteBufferSize:  w.config.WSWriteBufferSize,
	}

	conn, _, err := dialer.Dial(wsURL, header)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	w.connMu.Lock()
	w.conn = conn
	w.connMu.Unlock()
	defer func() {
		w.connMu.Lock()
		if w.conn == conn {
			w.conn = nil
		}
		w.connMu.Unlock()
	}()

	utils.Debugf("[VOLGA] WS connected")
	started := time.Now()

	for {
		select {
		case <-w.ctx.Done():
			return nil
		default:
		}

		deadline := time.Now().Add(w.config.WSReadTimeout)
		if w.config.MaxSessionAge > 0 {
			if rotate := started.Add(w.config.MaxSessionAge); rotate.Before(deadline) {
				deadline = rotate
			}
		}
		conn.SetReadDeadline(deadline)
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}

		w.handleMessage(msg)
		if w.config.MaxSessionAge > 0 && time.Since(started) >= w.config.MaxSessionAge {
			return fmt.Errorf("session rotation due")
		}
	}
}

func (w *wsListener) handleMessage(raw []byte) {
	var envelope struct {
		Operation string `json:"operation"`
		Message   string `json:"message"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return
	}

	if envelope.Operation == "ping" {
		return
	}
	if envelope.Operation != "SESSION" && envelope.Operation != "WORKER" {
		return
	}
	if envelope.Message == "" {
		return
	}

	var inner struct {
		T       string          `json:"t"`
		UserID  int             `json:"userId"`
		Bundle  json.RawMessage `json:"bundle"`
		Message json.RawMessage `json:"message"`
	}
	if err := json.Unmarshal([]byte(envelope.Message), &inner); err != nil {
		return
	}

	if auth := w.auth.Load(); auth != nil && inner.UserID == auth.UserID {
		return
	}

	switch inner.T {
	case "relay":
		w.handleRelayMessage(inner.Message)
	case "exchange":
		w.handleBundle(inner.Bundle)
	}
}

func (w *wsListener) handleRelayMessage(raw json.RawMessage) {
	var relay struct {
		Bundle []json.RawMessage `json:"bundle"`
	}
	if err := json.Unmarshal(raw, &relay); err != nil {
		return
	}
	for _, item := range relay.Bundle {
		w.handleBundleItem(item)
	}
}

func (w *wsListener) handleBundle(raw json.RawMessage) {
	var asArray []json.RawMessage
	if err := json.Unmarshal(raw, &asArray); err == nil {
		for _, item := range asArray {
			w.handleBundleItem(item)
		}
		return
	}

	var asObject struct {
		Value []json.RawMessage `json:"value"`
	}
	if err := json.Unmarshal(raw, &asObject); err == nil {
		for _, item := range asObject.Value {
			w.handleBundleItem(item)
		}
	}
}

func (w *wsListener) handleBundleItem(raw json.RawMessage) {
	var asObj struct {
		ID     string `json:"id"`
		Action string `json:"actionName"`
	}
	if err := json.Unmarshal(raw, &asObj); err == nil && asObj.Action != "" {
		if asObj.ID != "" {
			w.relay.SetFrontier(asObj.ID)
		}
		return
	}

	var asStr string
	if err := json.Unmarshal(raw, &asStr); err == nil && asStr != "" {
		decoded, err := base64.StdEncoding.DecodeString(asStr)
		if err != nil {
			return
		}
		packets := decodeBatch(decoded)
		w.stats.PacketsRecv.Add(uint64(len(packets)))
		w.stats.BytesReceived.Add(uint64(len(decoded)))
		for _, pkt := range packets {
			if len(pkt) != 1 || pkt[0] != 0 {
				w.stats.DataPacketsRecv.Add(1)
			}
			if w.onData != nil {
				w.onData(pkt)
			}
		}
	}
}

func decodeBatch(decoded []byte) [][]byte {
	var packets [][]byte
	for len(decoded) >= 2 {
		ln := int(binary.BigEndian.Uint16(decoded[:2]))
		decoded = decoded[2:]
		if ln == 0 || len(decoded) < ln {
			break
		}
		packets = append(packets, decoded[:ln])
		decoded = decoded[ln:]
	}
	if len(packets) == 0 && len(decoded) > 0 {
		packets = append(packets, decoded)
	}
	return packets
}

type YandexVolgaTransport struct {
	*transport.BaseTransport

	docURL string
	config VolgaConfig
	stats  *VolgaStats

	auth atomic.Pointer[volgaAuth]
	// linkMu guards relay and ws, which ApplyCookies replaces while the
	// stats loop and Stop use them.
	linkMu sync.Mutex
	relay  *relayClient
	ws     *wsListener

	onDataMu sync.RWMutex
	onData   func([]byte)

	cookieJar *cookiejar.Jar
	jarMu     sync.RWMutex

	errNotifier func(err error, transportName, url, html, reason string)

	keepAliveStop chan struct{}
}

func NewYandexVolgaTransport(docURL string, cfg transport.TransportConfig) *YandexVolgaTransport {
	return NewYandexVolgaTransportWithConfig(docURL, cfg, DefaultVolgaConfig())
}

// NewYandexVolgaTransportWithConfig is NewYandexVolgaTransport with a
// resource profile, e.g. SlimVolgaConfig on a phone.
func NewYandexVolgaTransportWithConfig(docURL string, cfg transport.TransportConfig, volga VolgaConfig) *YandexVolgaTransport {
	jar, _ := cookiejar.New(nil)
	volga.Network = cfg.Network
	return &YandexVolgaTransport{
		BaseTransport: transport.NewBaseTransport(cfg),
		docURL:        docURL,
		config:        volga,
		stats:         &VolgaStats{},
		cookieJar:     jar,
		keepAliveStop: make(chan struct{}),
	}
}

// SetErrorNotifier installs a callback for out-of-band errors such as
// ErrCaptchaRequired or ErrLoginRequired. Called once by the manager.
func (t *YandexVolgaTransport) SetErrorNotifier(fn func(err error, transportName, url, html, reason string)) {
	t.errNotifier = fn
}

func (t *YandexVolgaTransport) Start() error {
	if err := t.BaseTransport.Start(); err != nil {
		return err
	}

	utils.Debugf("[VOLGA] authorizing...")
	auth, err := authorizeWithJar(t.docURL, t.jar())
	if err != nil {
		if errors.Is(err, ErrCaptchaRequired) || errors.Is(err, ErrLoginRequired) {
			reason := "smartcaptcha"
			if errors.Is(err, ErrLoginRequired) {
				reason = "login"
			}
			if t.errNotifier != nil {
				t.errNotifier(err, "vyandex", authRequiredURL(err, t.docURL), "", reason)
			}
		}
		return fmt.Errorf("auth: %w", err)
	}
	t.startLinks(auth)

	go t.keepAliveLoop()
	go t.statsLoop()
	t.SetConnected(true)

	utils.Debugf("[VOLGA] transport started: user=%d", auth.UserID)
	return nil
}

// startLinks publishes auth and starts a relay and a WebSocket listener
// that share it.
func (t *YandexVolgaTransport) startLinks(auth *volgaAuth) {
	t.auth.Store(auth)
	relay := newRelayClient(&t.auth, t.config, t.stats)
	ws := newWSListener(&t.auth, func() (*volgaAuth, error) {
		return authorizeWithJar(t.docURL, t.jar())
	}, t.config, t.stats, relay, func(data []byte) {
		t.onDataMu.RLock()
		cb := t.onData
		t.onDataMu.RUnlock()
		if cb != nil {
			cb(data)
		}
		t.RecordReceive(len(data))
	})
	// A reconnect of the listener refreshes the authorization for both.
	relay.onAuthRejected = ws.RequestReconnect
	relay.Start()
	ws.Start()
	t.linkMu.Lock()
	t.relay, t.ws = relay, ws
	t.linkMu.Unlock()
}

// stopLinks stops the current relay and WebSocket listener.
func (t *YandexVolgaTransport) stopLinks() {
	t.linkMu.Lock()
	relay, ws := t.relay, t.ws
	t.linkMu.Unlock()
	if ws != nil {
		ws.Stop()
	}
	if relay != nil {
		relay.Stop()
	}
}

func (t *YandexVolgaTransport) Stop() error {
	select {
	case <-t.keepAliveStop:
	default:
		close(t.keepAliveStop)
	}
	t.stopLinks()
	t.SetConnected(false)
	return t.BaseTransport.Stop()
}

func (t *YandexVolgaTransport) Send(data []byte) error {
	t.linkMu.Lock()
	relay := t.relay
	t.linkMu.Unlock()
	if relay == nil {
		return fmt.Errorf("transport not started")
	}
	return relay.Send(data)
}

func (t *YandexVolgaTransport) Receive(callback func([]byte)) {
	t.onDataMu.Lock()
	t.onData = callback
	t.onDataMu.Unlock()
}

func (t *YandexVolgaTransport) IsConnected() bool {
	return t.BaseTransport.IsConnected()
}

func (t *YandexVolgaTransport) Stats() transport.TransportStats {
	base := t.BaseTransport.Stats()
	return transport.TransportStats{
		BytesSent:     t.stats.BytesSent.Load(),
		BytesReceived: t.stats.BytesReceived.Load(),
		PacketsSent:   t.stats.PacketsSent.Load(),
		PacketsRecv:   t.stats.PacketsRecv.Load(),
		Reconnects:    t.stats.WSReconnects.Load(),
		Connected:     t.IsConnected(),
		Uptime:        base.Uptime,
	}
}

func (t *YandexVolgaTransport) keepAliveLoop() {
	ticker := time.NewTicker(t.config.KeepAliveInterval)
	defer ticker.Stop()

	for {
		select {
		case <-t.keepAliveStop:
			return
		case <-ticker.C:
			if !t.IsRunning() {
				return
			}
			_ = t.Send([]byte{0x00})
		}
	}
}

func (t *YandexVolgaTransport) statsLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	var lastSent, lastBytes, lastHTTP, lastFailed, lastRecv, lastRecvBytes, lastBatches, lastBatched uint64
	var lastData, lastRecvData uint64
	var stalled stalledTraffic

	for {
		select {
		case <-t.keepAliveStop:
			return
		case <-ticker.C:
			sent := t.stats.PacketsSent.Load()
			bytes := t.stats.BytesSent.Load()
			httpReqs := t.stats.HTTPReqsSent.Load()
			failed := t.stats.HTTPReqsFailed.Load()
			recv := t.stats.PacketsRecv.Load()
			data := t.stats.DataPacketsQueued.Load()
			recvData := t.stats.DataPacketsRecv.Load()
			if stalled.Observe(data-lastData, recvData-lastRecvData) {
				utils.Debugf("[VOLGA] outbound traffic has no replies; refreshing the session")
				t.linkMu.Lock()
				ws := t.ws
				t.linkMu.Unlock()
				if ws != nil {
					ws.RequestReconnect()
				}
			}
			lastData, lastRecvData = data, recvData
			recvBytes := t.stats.BytesReceived.Load()
			batches := t.stats.BatchesSent.Load()
			batched := t.stats.PacketsBatched.Load()

			utils.Debugf("[VOLGA-STATS] send %d pkt/s (%d KB/s) | http %d req/s fail %d | batch %d (avg %.1f pkt) | recv %d pkt/s (%d KB/s) | busy %d/%d",
				(sent-lastSent)/5, (bytes-lastBytes)/5/1024,
				(httpReqs-lastHTTP)/5, failed-lastFailed,
				(batches-lastBatches)/5,
				float64(batched-lastBatched)/float64(maxU64(batches-lastBatches, 1)),
				(recv-lastRecv)/5, (recvBytes-lastRecvBytes)/5/1024,
				t.stats.WorkerBusy.Load(), t.config.WorkerCount)

			lastSent, lastBytes = sent, bytes
			lastHTTP, lastFailed = httpReqs, failed
			lastRecv, lastRecvBytes = recv, recvBytes
			lastBatches, lastBatched = batches, batched
		}
	}
}

// stalledTraffic spots a session that takes packets but returns nothing:
// user packets went out and no user packet came back for a minute (12
// five-second stats intervals). Idle time and any reply reset it.
type stalledTraffic struct {
	unanswered int
	pending    bool
}

func (s *stalledTraffic) Observe(sent, received uint64) bool {
	if received > 0 {
		s.unanswered = 0
		s.pending = false
		return false
	}
	if sent > 0 {
		s.pending = true
	}
	if !s.pending {
		return false
	}
	s.unanswered++
	if s.unanswered < 12 {
		return false
	}
	s.unanswered = 0
	s.pending = false
	return true
}

func maxU64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}

// jar returns the transport's shared cookie jar (never nil).
// LoadCookieFile imports a Netscape cookies.txt (yandex.ru cookies only)
// into the transport's cookie jar, so it opens the document signed in.
func (t *YandexVolgaTransport) LoadCookieFile(path string) error {
	return loadYandexCookies(path, t.jar())
}

func (t *YandexVolgaTransport) jar() *cookiejar.Jar {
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
// name -> value for the current document host.
func (t *YandexVolgaTransport) FetchCookies() (map[string]string, error) {
	auth := t.auth.Load()
	if auth == nil {
		return nil, fmt.Errorf("volga: not started")
	}
	out := make(map[string]string)
	for _, c := range auth.Cookies {
		out[c.Name] = c.Value
	}
	return out, nil
}

// ApplyCookies replaces the transport's cookie jar, updates the live auth's
// Cookies slice, and forces the current sessions to reconnect.
func (t *YandexVolgaTransport) ApplyCookies(values map[string]string) error {
	if len(values) == 0 {
		return nil
	}
	jar, _ := cookiejar.New(nil)
	u, _ := url.Parse(t.docURL)
	cookies := siteCookies(u, values)
	if u != nil {
		jar.SetCookies(u, cookies)
	}

	t.jarMu.Lock()
	t.cookieJar = jar
	t.jarMu.Unlock()

	if old := t.auth.Load(); old != nil {
		updated := *old
		updated.Cookies = cookies
		t.auth.Store(&updated)
	}

	utils.Debugf("[VOLGA] applied %d cookies, forcing reconnect", len(cookies))

	t.stopLinks()
	if t.IsRunning() {
		utils.SafeGo("volga.reconnect", func() {
			auth, err := authorizeWithJar(t.docURL, t.jar())
			if err != nil {
				utils.Debugf("[VOLGA] re-authorize: %v", err)
				return
			}
			t.startLinks(auth)
		})
	}
	return nil
}
