package transport

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"sync"
	"testing"
	"time"
)

// Parity makes any lost pieces of a group out, as many as arrived of it,
// wherever in the group they fell; one short of them, nothing.
func TestParityRepairsAnyLostPiecesOfAGroup(t *testing.T) {
	rnd := rand.New(rand.NewSource(7))
	for trial := 0; trial < 300; trial++ {
		k := 1 + rnd.Intn(fecPieces)
		pieces := make([][]byte, k)
		lens := make([]int, k)
		n := 0
		for i := range pieces {
			pieces[i] = make([]byte, 1+rnd.Intn(fecPieceBytes))
			rnd.Read(pieces[i])
			lens[i], n = len(pieces[i]), max(n, len(pieces[i]))
		}
		lost := 1 + rnd.Intn(k)
		have := append([][]byte(nil), pieces...)
		for _, i := range rnd.Perm(k)[:lost] {
			have[i] = nil
		}
		// As many parity pieces as losses, or one short; whichever of them.
		m := lost - rnd.Intn(2)
		par := map[int][]byte{}
		for _, j := range rnd.Perm(fecMaxParity)[:max(m, 0)] {
			par[j] = make([]byte, n)
			fecParity(par[j], pieces, j)
		}
		got := fecRepair(have, lens, par)
		if m < lost {
			if got != nil {
				t.Fatalf("k=%d, %d lost, %d parity: made something out of too little", k, lost, len(par))
			}
			continue
		}
		if got == nil {
			t.Fatalf("k=%d, %d lost, %d parity: nothing made out", k, lost, len(par))
		}
		for i, p := range got {
			if have[i] == nil {
				if !bytes.Equal(p, pieces[i]) {
					t.Fatalf("k=%d: piece %d made out different (%d bytes, want %d)", k, i, len(p), len(pieces[i]))
				}
			} else if p != nil {
				t.Fatalf("k=%d: piece %d arrived, and was made out too", k, i)
			}
		}
	}
}

// pickingLane is one end of an in-memory lane that drops what its pick says
// and delivers the rest in order after a delay.
type pickingLane struct {
	peer  *pickingLane
	drop  func(b []byte) bool
	delay time.Duration
	mu    sync.Mutex
	cb    func([]byte)
	once  sync.Once
	wire  chan lossyPkt
}

func (l *pickingLane) Start() error {
	l.once.Do(func() {
		l.wire = make(chan lossyPkt, 1<<16)
		go func() {
			for p := range l.wire {
				time.Sleep(time.Until(p.at))
				l.peer.mu.Lock()
				cb := l.peer.cb
				l.peer.mu.Unlock()
				if cb != nil {
					cb(p.b)
				}
			}
		}()
	})
	return nil
}
func (l *pickingLane) Stop() error { return nil }
func (l *pickingLane) Send(b []byte) error {
	if l.drop(b) {
		return nil
	}
	l.wire <- lossyPkt{at: time.Now().Add(l.delay), b: append([]byte(nil), b...)}
	return nil
}
func (l *pickingLane) Receive(cb func([]byte)) { l.mu.Lock(); l.cb = cb; l.mu.Unlock() }
func (l *pickingLane) IsConnected() bool       { return true }
func (l *pickingLane) Stats() TransportStats   { return TransportStats{Connected: true} }

// Over lanes that lose a fifth of the pieces, the receiver makes most of the
// losses out of parity, and what the lanes could not carry is resent: the
// frames come out whole and in order either way.
func TestParityMendsWhatTheLanesLose(t *testing.T) {
	old := codelTarget
	codelTarget = time.Minute // this is about the losses, not queue management
	defer func() { codelTarget = old }()
	const lanes, frames = 2, 4000
	var mu sync.Mutex
	dataDrops, parityDrops := 0, 0
	drop := func(b []byte) bool {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case len(b) > stripeHeader && b[0] == stripeMagic:
			dataDrops++
			return dataDrops%4 == 0 // a quarter of the pieces
		case len(b) > parityHeader && b[0] == stripeParityMagic:
			parityDrops++
			return parityDrops%10 == 0
		}
		return false
	}
	var aLanes, bLanes []Transport
	for i := 0; i < lanes; i++ {
		a := &pickingLane{drop: drop, delay: 20 * time.Millisecond}
		b := &pickingLane{drop: drop, delay: 20 * time.Millisecond}
		a.peer, b.peer = b, a
		aLanes, bLanes = append(aLanes, a), append(bLanes, b)
	}
	A, B := NewStripedTransport(aLanes), NewStripedTransport(bLanes)
	var gotMu sync.Mutex
	var got []uint32
	B.Receive(func(p []byte) { gotMu.Lock(); got = append(got, binary.BigEndian.Uint32(p)); gotMu.Unlock() })
	if err := A.Start(); err != nil {
		t.Fatal(err)
	}
	if err := B.Start(); err != nil {
		t.Fatal(err)
	}
	defer A.Stop()
	defer B.Stop()
	for i := 0; i < frames; i++ {
		p := make([]byte, 100)
		binary.BigEndian.PutUint32(p, uint32(i))
		if err := A.Send(p); err != nil {
			t.Fatal(err)
		}
		time.Sleep(400 * time.Microsecond)
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		gotMu.Lock()
		n := len(got)
		gotMu.Unlock()
		if n >= frames {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	gotMu.Lock()
	defer gotMu.Unlock()
	for i := 1; i < len(got); i++ {
		if got[i] <= got[i-1] {
			t.Fatalf("out of order at %d: %d after %d", i, got[i], got[i-1])
		}
	}
	if len(got) != frames {
		t.Fatalf("delivered %d of %d; %+v", len(got), frames, A.snd.snapshot())
	}
	if made := B.fec.made(); made < frames/20 {
		t.Fatalf("parity made out %d pieces of %d sent with a quarter lost: too few", made, frames)
	}
	t.Logf("delivered %d/%d: parity made out %d, resent %d (by timeout %d), parity pieces %d",
		len(got), frames, B.fec.made(), A.snd.rtx, A.snd.rtxTime, A.snd.fecMade)
}

// Parity goes out only to a receiver that an ack says makes pieces out of
// it; until then, and with a receiver that sends no trailer, none is sent.
func TestParityGoesOnlyToAReceiverThatMakesPiecesOut(t *testing.T) {
	fill := func(fec bool) (*sender, *reorderBuffer) {
		q := &sender{}
		q.init()
		q.fecOn = true
		for i := 0; i < fecPieces; i++ {
			q.enqueue([]byte{byte(i), 1, 2, 3})
		}
		r := newReorderBuffer(func([]byte, bool) {}, nil)
		r.fec = fec
		return q, r
	}
	now := time.Now()
	q, r := fill(true)
	out := q.pull(0, 2*fecPieces, now)
	if n := countParity(out); n != 0 {
		t.Fatalf("%d parity pieces before any ack said the receiver makes pieces out", n)
	}
	for i := 0; i < len(out); i++ {
		seq := binary.BigEndian.Uint32(out[i][1:5])
		r.push(seq, seq, []byte{0})
	}
	q.onAck(r.ackFrame(), now)
	drain(q, r, now) // the rest of the pieces, acked as they arrive
	drain(q, r, now.Add(100*time.Millisecond))
	if q.fecMade == 0 {
		t.Fatal("no parity once the ack said the receiver makes pieces out")
	}
	q, r = fill(false) // a receiver of a build that knows no parity
	drain(q, r, now)
	drain(q, r, now.Add(100*time.Millisecond))
	if q.fecMade != 0 || len(q.fecQ) != 0 {
		t.Fatalf("parity made (%d) for a receiver whose acks name no parity", q.fecMade)
	}
}

// drain pulls from q tick by tick, a tenth of a second in all, handing what
// leaves to the receiver r and feeding its ack back.
func drain(q *sender, r *reorderBuffer, now time.Time) {
	for t := now; t.Before(now.Add(100 * time.Millisecond)); t = t.Add(10 * time.Millisecond) {
		for _, b := range q.pull(0, 64, t) {
			if b[0] == stripeMagic {
				seq := binary.BigEndian.Uint32(b[1:5])
				r.push(seq, seq, []byte{0})
			}
		}
		q.onAck(r.ackFrame(), t)
	}
}

func countParity(out [][]byte) int {
	n := 0
	for _, b := range out {
		if b[0] == stripeParityMagic {
			n++
		}
	}
	return n
}

// A lone piece gets its parity - a second copy - once its group has waited
// for more, and the receiver that lost the piece makes it out.
func TestALonePieceGetsASecondCopy(t *testing.T) {
	q := &sender{}
	q.init()
	q.fecOn, q.fecPeer = true, true
	now := time.Now()
	q.enqueue(bytes.Repeat([]byte{7}, 100))
	out := q.pull(0, 12, now)
	if len(out) != 1 || out[0][0] != stripeMagic {
		t.Fatalf("one piece should leave, %d frames did", len(out))
	}
	seq := binary.BigEndian.Uint32(out[0][1:5])
	if again := q.pull(0, 12, now.Add(time.Millisecond)); countParity(again) != 0 {
		t.Fatal("parity of a group that has not waited for more pieces")
	}
	par := q.pull(0, 12, now.Add(fecFlush)) // the lane it is steered to: the only one
	if n := countParity(par); n != 1 {
		t.Fatalf("%d parity pieces for one piece, want its one second copy", n)
	}
	if k := int(par[0][9]); k != 1 || binary.BigEndian.Uint32(par[0][1:5]) != seq {
		t.Fatalf("parity of %d pieces from seq %d, want the one piece %d", k, binary.BigEndian.Uint32(par[0][1:5]), seq)
	}
	// The piece itself was lost on the way: made out from the parity.
	d := newFECDecoder()
	var put []byte
	d.takeParity(par[0], func(pseq, low uint32, piece []byte) {
		if pseq != seq {
			t.Fatalf("made out seq %d, want %d", pseq, seq)
		}
		put = append([]byte(nil), piece...)
	})
	if !bytes.Equal(put, append([]byte{0}, bytes.Repeat([]byte{7}, 100)...)) {
		t.Fatalf("the piece was not made out of its parity: %d bytes", len(put))
	}
}
