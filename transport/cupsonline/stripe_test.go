package cupsonline

import (
	"bytes"
	"encoding/binary"
	"sync/atomic"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// startStripedPair is startPair on the striped wire: the exit creates the
// rooms and prints the striped list, the client joins with it.
func startStripedPair(t *testing.T, cfg CupsonlineConfig) (exit, client *peer) {
	t.Helper()
	t.Setenv("CUPS_STRIPE", "")
	exit = mustStart(t, "", false, cfg)
	list := exit.RoomList()
	if _, striped, err := transport.UnpackRooms(list); err != nil || !striped {
		t.Fatalf("exit printed %q (striped=%v, %v), want a striped list", list, striped, err)
	}
	client = mustStart(t, list, true, cfg)
	if !client.striped {
		t.Fatal("client given a striped list must stripe")
	}
	waitFor(t, 5*time.Second, "all channels up", func() bool {
		return allConnected(exit) && allConnected(client)
	})
	return exit, client
}

// seqFrame is frame i of a stream: its index up front, then filler of a size
// that varies with i (up to ~30 KB, more than one cups message).
func seqFrame(i int) []byte {
	n := 40 + (i*7919)%30000
	b := make([]byte, 4+n)
	binary.BigEndian.PutUint32(b, uint32(i))
	for j := 4; j < len(b); j++ {
		b[j] = byte(i + j)
	}
	return b
}

// expectInOrder reads n frames and checks they are seqFrame(0..n-1), in order.
func expectInOrder(t *testing.T, p *peer, n int, within time.Duration) {
	t.Helper()
	deadline := time.After(within)
	for i := 0; i < n; i++ {
		select {
		case got := <-p.got:
			if !bytes.Equal(got, seqFrame(i)) {
				idx := -1
				if len(got) >= 4 {
					idx = int(binary.BigEndian.Uint32(got))
				}
				t.Fatalf("frame %d: got frame %d (%d bytes)", i, idx, len(got))
			}
		case <-deadline:
			t.Fatalf("only %d of %d frames arrived", i, n)
		}
	}
}

// sendWindowed pushes frames 0..n-1 without outrunning the far side by more
// than a window, the way TCP above the tunnel would: the stripe drops at the
// head of its queue (CoDel) once frames wait there longer than its target,
// so the window stays below what the slowest setup here moves in that time.
// It gives up when the receiving side has.
func sendWindowed(t *testing.T, from *peer, n int, received *atomic.Int64, rxDone <-chan struct{}) {
	t.Helper()
	window := int64(192 << 10)
	if raceEnabled {
		// A runner under -race moves far less than 192 KB in CoDel's 150 ms
		// target, so the stripe's queue would drop frames the in-order
		// tests count on.
		window = 64 << 10
	}
	var sent int64
	for i := 0; i < n; i++ {
		f := seqFrame(i)
		for sent-received.Load() > window {
			select {
			case <-rxDone:
				return
			case <-time.After(time.Millisecond):
			}
		}
		if err := from.Send(f); err != nil {
			t.Fatal(err)
		}
		sent += int64(len(f))
	}
}

func TestStripedFramesArriveInOrderBothWays(t *testing.T) {
	newLiveCups(t)
	cfg := fastConfig()
	exit, client := startStripedPair(t, cfg)

	const n = 300
	for _, dir := range []struct {
		name     string
		from, to *peer
	}{{"up", client, exit}, {"down", exit, client}} {
		t.Run(dir.name, func(t *testing.T) {
			var got atomic.Int64
			done := make(chan struct{})
			go func() {
				defer close(done)
				expectInOrderCounting(t, dir.to, n, 20*time.Second, &got)
			}()
			sendWindowed(t, dir.from, n, &got, done)
			<-done
		})
	}
	if used := roomsUsed(client); used < 2 {
		t.Fatalf("frames used only %d room(s), expected them spread", used)
	}
}

func TestStripedFramesSurviveRelayCoordinateRounding(t *testing.T) {
	f := newLiveCups(t)
	f.locked(func() { f.roundWideCoordinates = true })
	exit, client := startStripedPair(t, fastConfig())
	for _, path := range [][2]*peer{{client, exit}, {exit, client}} {
		for i := 0; i < 3; i++ {
			if err := path[0].Send(seqFrame(i)); err != nil {
				t.Fatal(err)
			}
		}
		expectInOrder(t, path[1], 3, 5*time.Second)
	}
}

// The live server deletes a room whose call carries more than
// maxCursorsPerCall cursors or a coordinate over cursorNumberMax (measured
// 08.12.2026) and relays what it keeps exact: the wire stays inside both
// and nothing arrives changed.
func TestStripedCallsKeepToTheServerLimits(t *testing.T) {
	f := newLiveCups(t)
	f.locked(func() { f.roundWideCoordinates = true })
	exit, client := startStripedPair(t, fastConfig())
	const n = 40
	for _, path := range [][2]*peer{{client, exit}, {exit, client}} {
		for i := 0; i < n; i++ {
			f := make([]byte, 1600)
			binary.BigEndian.PutUint32(f, uint32(i))
			for j := 4; j < len(f); j++ {
				f[j] = byte(i ^ j)
			}
			if err := path[0].Send(f); err != nil {
				t.Fatal(err)
			}
		}
		deadline := time.After(20 * time.Second)
		for i := 0; i < n; i++ {
			select {
			case b := <-path[1].got:
				if len(b) != 1600 || int(binary.BigEndian.Uint32(b)) != i {
					t.Fatalf("frame %d mismatch: len=%d", i, len(b))
				}
				for j := 4; j < len(b); j++ {
					if b[j] != byte(i^j) {
						t.Fatalf("frame %d corrupted at byte %d: got %02x want %02x", i, j, b[j], byte(i^j))
					}
				}
			case <-deadline:
				t.Fatalf("timed out waiting for frame %d/%d", i, n)
			}
		}
	}
	if v := f.violated(); v != 0 {
		t.Fatalf("%d call(s) went over the server's limits, the rooms would be deleted", v)
	}
	if mc := f.maxCursorsSeen(); mc > maxCursorsPerCall || mc < maxCursorsPerCall-8 {
		t.Fatalf("the fullest call carried %d cursors, want %d", mc, maxCursorsPerCall)
	}
}

// pushFor sends frames of about a kilobyte for d, never more than a few
// ahead of what the far side took, and counts the bytes that arrived in
// got until the returned func is called.
func pushFor(t *testing.T, from, exit *peer, d time.Duration, got *atomic.Int64) (stop func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		for {
			select {
			case b := <-exit.got:
				got.Add(int64(len(b)))
			case <-done:
				return
			}
		}
	}()
	frame := bytes.Repeat([]byte{0x5a}, 1000)
	var sent int64
	deadline := time.After(d)
loop:
	for {
		select {
		case <-deadline:
			break loop
		default:
		}
		if sent-got.Load() > 8<<10 {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		if err := from.Send(frame); err != nil {
			t.Fatal(err)
		}
		sent += int64(len(frame))
	}
	return func() { close(done) }
}

// The server takes only so many requests a minute from one address, and
// over it answers 429 (see rpcBudget): the rooms draw from one budget, and
// nothing is ever refused.
func TestStripeKeepsToTheRequestQuota(t *testing.T) {
	f := newLiveCups(t)
	// Both peers are one address here: each sends its 20 a second.
	f.locked(func() { f.quota = 300 })
	cfg := fastConfig()
	cfg.RPCRate = 20 // 4 s of turns, the tokens the bucket starts with included
	exit, client := startStripedPair(t, cfg)
	var got atomic.Int64
	stop := pushFor(t, client, exit, 4*time.Second, &got)
	stop()
	if n := f.refused(); n != 0 {
		t.Fatalf("%d request(s) answered 429: the rooms did not keep to one budget", n)
	}
	if got.Load() == 0 {
		t.Fatal("nothing arrived")
	}
	t.Logf("%.1f KB in 4 s, no refusal", float64(got.Load())/1024)
}

// A 429 means the server is refusing the address, not one room: every room
// stops, so the requests already out are the last to be refused.
func TestStripeStopsEveryRoomOnARefusal(t *testing.T) {
	f := newLiveCups(t)
	f.locked(func() { f.quota = 30 })
	cfg := fastConfig()
	cfg.RPCRate = 40 // well over: the refusal is sure to come
	exit, client := startStripedPair(t, cfg)
	var got atomic.Int64
	stop := pushFor(t, client, exit, 3*time.Second, &got)
	stop()
	n := f.refused()
	// What was in flight when the first refusals came back (a window on
	// every room of either peer), and one more apiece from the rooms
	// already past the budget: far from the hundreds an unhalted stripe
	// would draw.
	most := 2 * cfg.NumRooms * (cfg.SendWindow + 2)
	if n == 0 || n > most {
		t.Fatalf("%d request(s) answered 429, want the first refusal and what was in flight (at most %d)", n, most)
	}
}

func expectInOrderCounting(t *testing.T, p *peer, n int, within time.Duration, got *atomic.Int64) {
	if raceEnabled {
		within *= 4 // a runner under -race is 5-10x slower
	}
	deadline := time.After(within)
	for i := 0; i < n; i++ {
		select {
		case b := <-p.got:
			if !bytes.Equal(b, seqFrame(i)) {
				idx := -1
				if len(b) >= 4 {
					idx = int(binary.BigEndian.Uint32(b))
				}
				t.Errorf("frame %d: got frame %d (%d bytes)", i, idx, len(b))
				return
			}
			got.Add(int64(len(b)))
		case <-deadline:
			t.Errorf("only %d of %d frames arrived", i, n)
			return
		}
	}
}

// A room's socket drops mid-stream: what was in flight on it is resent on
// the others, and the far side still gets every frame once and in order.
func TestStripedStreamSurvivesDroppedSocket(t *testing.T) {
	f := newLiveCups(t)
	cfg := fastConfig()
	cfg.SendInterval = 2 * time.Millisecond
	exit, client := startStripedPair(t, cfg)

	const n = 400
	var got atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		expectInOrderCounting(t, exit, n, 30*time.Second, &got)
	}()
	go func() {
		time.Sleep(150 * time.Millisecond)
		f.dropConns(client.wss[0].roomUUID)
	}()
	sendWindowed(t, client, n, &got, done)
	<-done
}

// The server swallows some messages (a room near its limit): on the striped
// wire a message holds whole pieces, so a lost one costs only its pieces,
// which are resent, and the stream never falls out of step.
func TestStripedStreamSurvivesLostMessages(t *testing.T) {
	f := newLiveCups(t)
	f.locked(func() { f.dropEvery = 7 })
	cfg := fastConfig()
	cfg.SendInterval = time.Millisecond
	exit, client := startStripedPair(t, cfg)
	const n = 300
	for _, dir := range []struct {
		name     string
		from, to *peer
	}{{"up", client, exit}, {"down", exit, client}} {
		t.Run(dir.name, func(t *testing.T) {
			var got atomic.Int64
			done := make(chan struct{})
			go func() {
				defer close(done)
				expectInOrderCounting(t, dir.to, n, 30*time.Second, &got)
			}()
			sendWindowed(t, dir.from, n, &got, done)
			<-done
		})
	}
}

// The point of the stripe: every room has its own send clock, so three rooms
// carry about three times what one does.
func TestStripedRoomsAddUp(t *testing.T) {
	if raceEnabled {
		t.Skip("a throughput measurement: meaningless under the race detector")
	}
	rate := func(rooms int) float64 {
		newLiveCups(t)
		cfg := fastConfig()
		cfg.NumRooms = rooms
		// A call carries one piece and a room makes a call per RPCInterval:
		// each room's own clock is the limit, not the CPU.
		cfg.RPCInterval = 4 * time.Millisecond
		exit, client := startStripedPair(t, cfg)
		const n = 80 // ~1.2 MB
		var got atomic.Int64
		start := time.Now()
		done := make(chan struct{})
		go func() {
			// Counts what arrives; order and completeness are the other
			// tests' business (here a CoDel drop is allowed).
			defer close(done)
			deadline := time.After(60 * time.Second)
			for i := 0; i < n; i++ {
				select {
				case b := <-exit.got:
					got.Add(int64(len(b)))
					if int(binary.BigEndian.Uint32(b)) == n-1 {
						return
					}
				case <-deadline:
					t.Errorf("%d room(s): only %d bytes arrived", rooms, got.Load())
					return
				}
			}
		}()
		sendWindowed(t, client, n, &got, done)
		<-done
		r := float64(got.Load()) / time.Since(start).Seconds()
		t.Logf("%d room(s): %.2f MB/s", rooms, r/1e6)
		exit.Stop()
		client.Stop()
		return r
	}
	one := rate(1)
	three := rate(3)
	if three < 2*one {
		t.Fatalf("3 rooms gave %.2f MB/s against %.2f MB/s on one: the rooms do not add up", three/1e6, one/1e6)
	}
}

// An old list (bare array) keeps the old wire on both roles, so a new build
// still talks to exits and clients from before the stripe.
func TestOldRoomListKeepsOldWire(t *testing.T) {
	// The old wire's six-byte numbers are over the live server's limits (it
	// deletes the room for the first message), so this reaches only a relay
	// from before them: the format is what is under test here.
	newFakeCups(t)
	exit, client := startPair(t, fastConfig())
	if exit.striped || client.striped {
		t.Fatalf("old list: exit striped=%v client striped=%v, want neither", exit.striped, client.striped)
	}
	if exit.stripe.Load() != nil || client.stripe.Load() != nil {
		t.Fatal("old list must not run a stripe")
	}
	deliver(t, client, exit, []byte("old-wire"), 2*time.Second)
}

// The window hint is the budget's pieces a second times inflightTime: with
// the default budget 32805 bytes, less with a smaller rate, and none for a
// node that is not limited.
func TestInflightBytesIsTheBudgetTimesItsTime(t *testing.T) {
	tr := NewCupsonlineTransport("", transport.DefaultConfig(), false)
	for _, c := range []struct {
		rate float64
		want int
	}{{0, 32805}, {8, 17496}, {-1, 0}} {
		tr.config.RPCRate = c.rate
		if got := tr.InflightBytes(); got != c.want {
			t.Fatalf("RPCRate %v: window hint %d, want %d", c.rate, got, c.want)
		}
	}
}
