package transport

import (
	"testing"
	"time"
)

// slowWire is a carrier that declares what it can have in flight, as a
// document's cursor channel does: a few kilobytes a second.
type slowWire struct {
	*startCountingWire
	inflight int
}

func (w *slowWire) InflightBytes() int { return w.inflight }

var _ WindowHinter = (*slowWire)(nil)

// wiredPair is a client and an exit session over the carriers build gives
// each side, by name, all of one priority.
func wiredPair(t *testing.T, build func(string, *startCountingWire) Transport, names ...string) (client, exit *Session) {
	t.Helper()
	var err error
	if client, err = NewSession(testParams, false); err != nil {
		t.Fatal(err)
	}
	if exit, err = NewSession(testParams, true); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*Session{client, exit} {
		s.restartMin, s.restartMax = 10*time.Millisecond, 20*time.Millisecond
		s.handshakeTimeout = 3 * time.Second
	}
	for _, name := range names {
		a, b := &startCountingWire{}, &startCountingWire{}
		a.peer, b.peer = &b.negotiationWire, &a.negotiationWire
		if err := client.AddTransport(name, build(name, a), testSessionSecret, testSessionCtx, 100); err != nil {
			t.Fatal(err)
		}
		if err := exit.AddTransport(name, build(name, b), testSessionSecret, testSessionCtx, 100); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _ = client.Stop(); _ = exit.Stop() })
	return client, exit
}

func slowBuild(name string, w *startCountingWire) Transport {
	if name == "slow" {
		return &slowWire{w, 12 << 10}
	}
	if name == "slower" {
		return &slowWire{w, 6 << 10}
	}
	return w
}

// A session reports the window of its slow carriers, the smallest of them.
func TestSessionReportsTheSmallestCarrierWindow(t *testing.T) {
	client, exit := wiredPair(t, slowBuild, "slow", "slower")
	startPair(t, client, exit)
	eventually(t, "the carriers' smallest window to be reported", func() bool { return client.InflightBytes() == 6<<10 })
	if got := exit.InflightBytes(); got != 6<<10 {
		t.Fatalf("the exit reports a window of %d, want 6144 too", got)
	}
}

// A carrier of the same group that declares nothing may be a fast one: then
// there is no hint, and the tunnel keeps the buffers of a fast path.
func TestSessionReportsNoWindowWhenACarrierSaysNothing(t *testing.T) {
	client, exit := wiredPair(t, slowBuild, "slow", "plain")
	startPair(t, client, exit)
	eventually(t, "both carriers to be live", func() bool { return client.IsConnected() && exit.IsConnected() })
	time.Sleep(100 * time.Millisecond)
	if got := client.InflightBytes(); got != 0 {
		t.Fatalf("a slow carrier next to one that says nothing: window %d, want none", got)
	}
}
