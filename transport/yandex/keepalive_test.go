package yandex

import (
	"encoding/base64"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// cursorFrame: the numeric prefix and the Base64 body of a cursor message.
var cursorFrame = regexp.MustCompile(`"cursor":"(\d+);([^"]+)"`)

// keepAlivePayload: the decoded bytes of a keep-alive cursor, with a check
// that the cursor is one the document server accepts (its numeric prefix is
// the length of what it decodes to).
func keepAlivePayload(t *testing.T, msg string) []byte {
	t.Helper()
	m := cursorFrame.FindStringSubmatch(msg)
	if m == nil {
		t.Fatalf("keepalive is not a cursor: %s", msg)
	}
	declared := m[1]
	body := m[2]
	n, err := strconv.Atoi(declared)
	if err != nil {
		t.Fatalf("keepalive cursor prefix %q is not a number", declared)
	}
	payload, err := base64.StdEncoding.DecodeString(body)
	if err != nil {
		t.Fatalf("keepalive cursor is not Base64: %s", msg)
	}
	if len(payload) != n {
		// The server answers a mismatch with "disconnectReason 4004 access
		// deny" (measured live 08.12.2026).
		t.Fatalf("keepalive cursor declares %d B but decodes to %d B", n, len(payload))
	}
	return payload
}

func TestKeepAliveVariesAndStaysRecognizable(t *testing.T) {
	sizes := map[int]bool{}
	for i := 0; i < 200; i++ {
		msg := keepAliveMessage()
		payload := keepAlivePayload(t, msg)
		// The marker leads the payload: that is how a peer tells a keep-alive
		// from a packet.
		if !strings.HasPrefix(string(payload), keepAliveMarker) {
			t.Fatalf("keepalive without the marker: %x", payload)
		}
		sizes[len(payload)] = true
	}
	if len(sizes) < 10 {
		t.Fatalf("keepalive sizes barely vary: %d distinct", len(sizes))
	}

	base := 10 * time.Second
	delays := map[time.Duration]bool{}
	for i := 0; i < 200; i++ {
		d := keepAliveDelay(base)
		if d < base/2 || d >= base*3/2 {
			t.Fatalf("delay %v outside [%v, %v)", d, base/2, base*3/2)
		}
		delays[d] = true
	}
	if len(delays) < 100 {
		t.Fatalf("keepalive delays barely vary: %d distinct", len(delays))
	}
}

// Our own data frames are encrypted and start with the marker with
// negligible probability.
func TestHandleMessageDropsPaddedKeepAlive(t *testing.T) {
	tr := NewYandexDocsTransport("https://docs.example/d", transport.DefaultConfig())
	got := false
	tr.Receive(func([]byte) { got = true })
	tr.handleMessage(nil, []byte(keepAliveMessage()))
	if got {
		t.Fatal("a padded keepalive was delivered as data")
	}
	// A keep-alive of a node that carries the marker in the clear.
	tr.handleMessage(nil, []byte(`42["message",{"type":"cursor","cursor":"18;---KA---abc"}]`))
	if got {
		t.Fatal("a clear-text keepalive was delivered as data")
	}
	tr.handleMessage(nil, []byte(`42["message",{"type":"cursor","cursor":"3;AQID"}]`))
	if !got {
		t.Fatal("control: a data cursor was not delivered")
	}
}
