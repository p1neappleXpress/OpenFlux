package transport

import (
	"bytes"
	"sync"
	"testing"
	"time"
)

// gateInner is a carrier that holds its first frame until released, says the
// given bytes of frames wait in it (Backlogged), and notes which frames it was
// asked to take as urgent.
type gateInner struct {
	fakeTransport
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	backlog int
	urgent  []int // indexes of the frames that were urgent
}

func (g *gateInner) take(data []byte) error {
	g.once.Do(func() {
		close(g.entered)
		<-g.release
	})
	return g.fakeTransport.Send(data)
}

func (g *gateInner) Send(data []byte) error { return g.take(data) }

func (g *gateInner) SendUrgent(data []byte) error {
	g.mu.Lock()
	g.urgent = append(g.urgent, len(g.sent)) // this frame's index
	g.mu.Unlock()
	return g.take(data)
}

func (g *gateInner) Backlog() int { return g.backlog }

func (g *gateInner) frames() ([][]byte, []int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([][]byte(nil), g.sent...), append([]int(nil), g.urgent...)
}

func markedPacket(mark byte, n int) []byte {
	p := bytes.Repeat([]byte{mark}, n)
	p[0], p[1] = mark, 0xA5
	return p
}

// Data waits behind a frame the carrier has not taken yet, and then a small
// packet comes: it leaves with the next frame, ahead of that data, and the
// carrier is asked for the frame as urgent. The data is not held back for it:
// every packet arrives, each once, the data in its order.
// fastOn asks for the small packets to go ahead (OPENFLUX_FAST_BYTES); off is
// the default.
func fastOn(t *testing.T) {
	t.Helper()
	t.Setenv("OPENFLUX_FAST_BYTES", "1100")
}

func TestASmallPacketLeavesAheadOfTheDataThatWaits(t *testing.T) {
	fastOn(t)
	inner := &gateInner{entered: make(chan struct{}), release: make(chan struct{})}
	b := NewBatchedTransport(inner)
	b.lingerMs = 1
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	defer b.Stop()
	for i := 0; i < 6; i++ { // more than one frame of data
		if err := b.Send(markedPacket(0x10+byte(i), 1500)); err != nil {
			t.Fatal(err)
		}
	}
	<-inner.entered // the carrier holds the first frame; the rest of the data waits
	for i := 0; i < 6; i++ {
		if err := b.Send(markedPacket(0x20+byte(i), 1500)); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Send(markedPacket(0x7E, 200)); err != nil { // a reply a person waits for
		t.Fatal(err)
	}
	close(inner.release)

	frames, urgent := waitPackets(t, inner, 13)
	for _, p := range decodeFrame(t, frames[0]) {
		if p[0] == 0x7E {
			t.Fatal("the small packet waited for the carrier behind the first frame")
		}
	}
	// Its frame is its own: no data with it, and small enough for one lane packet.
	if second := decodeFrame(t, frames[1]); len(second) != 1 || second[0][0] != 0x7E {
		t.Fatalf("the frame after it holds %d packets, the first %02x; want the small one alone", len(second), firstByte(second))
	}
	if len(frames[1]) > 1300 {
		t.Fatalf("the small packet's frame is %d bytes: more than one lane packet", len(frames[1]))
	}
	if len(urgent) != 1 || urgent[0] != 1 {
		t.Fatalf("urgent frames %v, want exactly the one after the first", urgent)
	}
	var marks []byte
	for _, p := range allPackets(t, frames) {
		marks = append(marks, p[0])
	}
	want := []byte{0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x7E}
	seen := map[byte]int{}
	var data []byte
	for _, m := range marks {
		seen[m]++
		if m != 0x7E {
			data = append(data, m)
		}
	}
	for _, m := range want {
		if seen[m] != 1 {
			t.Fatalf("packet %02x went through %d times, want once (%v)", m, seen[m], marks)
		}
	}
	if !bytes.Equal(data, want[:12]) {
		t.Fatalf("the data changed order: %v", data)
	}
}

// A carrier that knows no urgency gets the small packet first all the same,
// in an ordinary frame.
func TestASmallPacketIsFirstForACarrierWithoutUrgency(t *testing.T) {
	fastOn(t)
	inner := &blockedInnerTransport{entered: make(chan struct{}), release: make(chan struct{})}
	b := NewBatchedTransport(inner)
	b.lingerMs = 0 // the first frame is the one packet the carrier takes, the rest waits behind it
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	defer b.Stop()
	if err := b.Send(markedPacket(0x30, 1500)); err != nil {
		t.Fatal(err)
	}
	<-inner.entered // the carrier holds that one; nothing else was waiting for it
	for i := 1; i < 4; i++ {
		if err := b.Send(markedPacket(0x30+byte(i), 1500)); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Send(markedPacket(0x7E, 200)); err != nil {
		t.Fatal(err)
	}
	inner.releaseOnce.Do(func() { close(inner.release) })
	deadline := time.Now().Add(3 * time.Second)
	for inner.sendCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	inner.mu.Lock()
	sent := append([][]byte(nil), inner.sent...)
	inner.mu.Unlock()
	if len(sent) != 3 {
		t.Fatalf("%d frames, want the one the carrier held, the small packet's own, and the data's", len(sent))
	}
	if pkts := decodeFrame(t, sent[1]); len(pkts) != 1 || pkts[0][0] != 0x7E {
		t.Fatalf("the second frame holds %d packets, the first %02x; want the small one alone", len(pkts), firstByte(pkts))
	}
	if pkts := decodeFrame(t, sent[2]); len(pkts) != 3 || pkts[0][0] != 0x31 || pkts[2][0] != 0x33 {
		t.Fatalf("the third frame holds %d packets; want the three that waited, in order", len(pkts))
	}
}

// Off is the default: no size is marked fast unless OPENFLUX_FAST_BYTES asks,
// every packet keeps its place, and no frame is urgent.
func TestNoPacketIsFastWhenNoSizeIs(t *testing.T) {
	inner := &gateInner{entered: make(chan struct{}), release: make(chan struct{})}
	b := NewBatchedTransport(inner)
	if b.fastBytes != 0 {
		t.Fatalf("packets up to %d bytes go ahead unasked; want it off by default", b.fastBytes)
	}
	b.lingerMs = 1
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	defer b.Stop()
	for i := 0; i < 12; i++ {
		size := 1500
		if i%2 == 1 {
			size = 200
		}
		if err := b.Send(markedPacket(0x10+byte(i), size)); err != nil {
			t.Fatal(err)
		}
		if i == 5 {
			<-inner.entered
		}
	}
	close(inner.release)
	frames, urgent := waitPackets(t, inner, 12)
	if len(urgent) != 0 {
		t.Fatalf("urgent frames %v with no size marked fast", urgent)
	}
	for i, p := range allPackets(t, frames) {
		if p[0] != 0x10+byte(i) {
			t.Fatalf("packet %d is %02x: the order changed", i, p[0])
		}
	}
}

// A large packet or two among small ones is no download: the small ones keep
// their turn. What holds the lanes may all be down in the carrier, and it says
// so (Backlogged): then they go ahead.
func TestASmallPacketGoesAheadOnlyOfADownload(t *testing.T) {
	fastOn(t)
	run := func(backlog int) (marks []byte, urgent []int) {
		inner := &gateInner{entered: make(chan struct{}), release: make(chan struct{}), backlog: backlog}
		b := NewBatchedTransport(inner)
		b.lingerMs = 1
		if err := b.Start(); err != nil {
			t.Fatal(err)
		}
		defer b.Stop()
		for i := 0; i < 6; i++ {
			if err := b.Send(markedPacket(0x40+byte(i), 200)); err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				<-inner.entered // five small packets wait, and not one large
			}
		}
		if err := b.Send(markedPacket(0x60, 1500)); err != nil {
			t.Fatal(err)
		}
		if err := b.Send(markedPacket(0x7E, 200)); err != nil {
			t.Fatal(err)
		}
		close(inner.release)
		frames, urgent := waitPackets(t, inner, 8)
		for _, p := range allPackets(t, frames) {
			marks = append(marks, p[0])
		}
		return marks, urgent
	}
	// Nothing said to wait below: one large packet is not enough, and the small one keeps its turn.
	if marks, urgent := run(0); !bytes.Equal(marks, []byte{0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x60, 0x7E}) || len(urgent) != 0 {
		t.Fatalf("with one large packet waiting: %v, urgent %v", marks, urgent)
	}
	// The carrier holds 64 KB: every small packet is urgent, in frames of their own (one lane packet
	// each), and the last leaves ahead of the large one.
	if marks, urgent := run(64 << 10); !bytes.Equal(marks, []byte{0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x7E, 0x60}) || !bytes.Equal(ints(urgent), []byte{0, 1, 2}) {
		t.Fatalf("with the carrier backlogged: %v, urgent %v", marks, urgent)
	}
}

// waitPackets waits until want packets went through, and gives the frames and
// the urgent ones.
func waitPackets(t *testing.T, inner *gateInner, want int) ([][]byte, []int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		frames, urgent := inner.frames()
		n := countPackets(t, frames)
		if n == want {
			return frames, urgent
		}
		if n > want || time.Now().After(deadline) {
			t.Fatalf("%d packets through, want %d", n, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func ints(v []int) []byte {
	b := make([]byte, len(v))
	for i, n := range v {
		b[i] = byte(n)
	}
	return b
}

// allPackets are the packets of the frames, in the order they were sent.
func allPackets(t *testing.T, frames [][]byte) [][]byte {
	t.Helper()
	var pkts [][]byte
	for _, f := range frames {
		pkts = append(pkts, decodeFrame(t, f)...)
	}
	return pkts
}

func countPackets(t *testing.T, frames [][]byte) int {
	t.Helper()
	return len(allPackets(t, frames))
}

func decodeFrame(t *testing.T, frame []byte) [][]byte {
	t.Helper()
	pkts, err := decodeBatch(frame)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	return pkts
}

func firstByte(pkts [][]byte) byte {
	if len(pkts) == 0 || len(pkts[0]) == 0 {
		return 0
	}
	return pkts[0][0]
}
