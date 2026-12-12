package transport

import (
	"bytes"
	"encoding/binary"
	"sync"
	"testing"
	"time"
)

// An urgent frame leaves ahead of the frames that waited before it, whole and
// marked; the frame being cut into pieces when it came is finished first, for
// the receiver puts a frame together from consecutive pieces.
func TestAnUrgentFrameLeavesAheadOfTheQueue(t *testing.T) {
	old := codelTarget
	codelTarget = time.Minute // nothing is to be dropped while this runs
	defer func() { codelTarget = old }()
	q := &sender{}
	q.init()
	q.lane[0].noPace = true
	now := time.Now()
	q.enqueue(bytes.Repeat([]byte{1}, 3*stripePieceBytes+100)) // four pieces
	q.enqueue(bytes.Repeat([]byte{2}, 500))
	if out := q.pull(0, 3, now); len(out) != 3 {
		t.Fatalf("%d pieces left, want 3", len(out))
	}
	q.enqueueUrgent(bytes.Repeat([]byte{9}, 700))
	out := q.pull(0, 64, now.Add(10*time.Millisecond))
	if len(out) != 3 {
		t.Fatalf("%d pieces left, want the frame's last piece, the urgent frame and the third frame", len(out))
	}
	if flag := out[0][stripeHeader]; flag != pieceCont {
		t.Fatalf("first out has flag %d, want the last piece of the frame in progress", flag)
	}
	urgent, third := out[1], out[2]
	if flag := urgent[stripeHeader]; flag != pieceFast {
		t.Fatalf("the urgent frame has flag %d, want pieceFast alone: whole, in one piece", flag)
	}
	if !bytes.Equal(urgent[stripeHeader+1:], bytes.Repeat([]byte{9}, 700)) {
		t.Fatal("the urgent frame did not come out whole")
	}
	if flag := third[stripeHeader]; flag != 0 {
		t.Fatalf("an ordinary frame has flag %d, want 0", flag)
	}
	for i := 1; i < len(out); i++ {
		if binary.BigEndian.Uint32(out[i-1][1:5])+1 != binary.BigEndian.Uint32(out[i][1:5]) {
			t.Fatalf("pieces %d and %d are not in seq order", i-1, i)
		}
	}
	if q.fastSent != 1 {
		t.Fatalf("%d urgent pieces counted, want 1", q.fastSent)
	}
}

// The receiver hands an urgent piece up the moment it arrives, not when the
// hole before it closes; it is filed all the same - counted once, and not
// delivered a second time when its turn comes.
func TestAnUrgentPieceIsHandedUpWithoutWaitingForTheHole(t *testing.T) {
	var mu sync.Mutex
	var got [][]byte
	r := newReorderBuffer(func(b []byte, _ bool) {
		mu.Lock()
		got = append(got, append([]byte(nil), b...))
		mu.Unlock()
	}, nil)
	done := make(chan struct{})
	defer close(done)
	go r.run(done)

	r.push(20, 20, []byte{0, 1})
	r.push(22, 20, []byte{pieceFast, 9}) // 21 is missing, and 22 does not wait for it
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d pieces handed up with a hole open, want 2", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	r.push(21, 20, []byte{0, 2})
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	want := [][]byte{{0, 1}, {pieceFast, 9}, {0, 2}} // flag byte and all: deliverPiece takes the flag off
	if len(got) != len(want) {
		t.Fatalf("%d pieces handed up, want %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("piece %d = %v, want %v", i, got[i], want[i])
		}
	}
	if d, _, late, _, _ := r.snapshot(); d != 3 || late != 0 {
		t.Fatalf("delivered=%d late=%d, want 3 and 0", d, late)
	}
}

// Through a stripe pair: a small frame sent while a big one is held up by a
// lost piece reaches the far end first, whole; the big one follows, whole, once
// its piece is resent - a round trip later than the small frame.
func TestAnUrgentFramePassesAHoleInTheBulk(t *testing.T) {
	const delay = 150 * time.Millisecond // each way: the small frame needs one, a resend two
	var mu sync.Mutex
	dropped := false
	drop := func(b []byte) bool {
		if len(b) <= stripeHeader || b[0] != stripeMagic {
			return false
		}
		mu.Lock()
		defer mu.Unlock()
		if dropped {
			return false
		}
		dropped = true
		return true // the first piece of the bulk frame
	}
	a, b := &pickingLane{drop: drop, delay: delay}, &pickingLane{drop: drop, delay: delay}
	a.peer, b.peer = b, a
	A, B := NewStripedTransport([]Transport{a}), NewStripedTransport([]Transport{b})
	var gotMu sync.Mutex
	var got [][]byte
	B.Receive(func(p []byte) {
		gotMu.Lock()
		got = append(got, append([]byte(nil), p...))
		gotMu.Unlock()
	})
	if err := A.Start(); err != nil {
		t.Fatal(err)
	}
	if err := B.Start(); err != nil {
		t.Fatal(err)
	}
	defer A.Stop()
	defer B.Stop()

	bulk := bytes.Repeat([]byte{5}, 3*stripePieceBytes+100) // four pieces
	small := bytes.Repeat([]byte{8}, 300)
	if err := A.Send(bulk); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if err := A.SendUrgent(small); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(delay + 100*time.Millisecond)
	for {
		gotMu.Lock()
		n := len(got)
		gotMu.Unlock()
		if n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the small frame did not get through while the bulk frame's first piece was missing")
		}
		time.Sleep(5 * time.Millisecond)
	}
	gotMu.Lock()
	first := append([]byte(nil), got[0]...)
	gotMu.Unlock()
	if !bytes.Equal(first, small) {
		t.Fatalf("the first frame through is %d bytes, want the %d bytes of the small frame", len(first), len(small))
	}

	deadline = time.Now().Add(5 * time.Second)
	for {
		gotMu.Lock()
		n := len(got)
		gotMu.Unlock()
		if n >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d frames through, want the bulk frame too", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
	gotMu.Lock()
	defer gotMu.Unlock()
	if n := len(got); n != 2 {
		t.Fatalf("%d frames through, want 2", n)
	}
	if !bytes.Equal(got[1], bulk) {
		t.Fatalf("the bulk frame came out %d bytes, want %d", len(got[1]), len(bulk))
	}
}

// armed sets the lanes up for fastAgain: no pacing, and a loss figure.
func (q *sender) armed(lanes int, loss float64, now time.Time) {
	for i := 0; i < lanes; i++ {
		l := &q.lane[i]
		l.noPace, l.started, l.statAt = true, true, now
		l.loss, l.lossAt = loss, now
	}
}

func ackOf(seq uint32) []byte {
	b := make([]byte, ackHeader)
	b[0] = stripeAckMagic
	binary.BigEndian.PutUint32(b[1:5], seq+1) // everything up to it arrived
	binary.BigEndian.PutUint32(b[5:9], seq)
	return b
}

// While the lanes lose, every lane carries a small packet, and each carries
// it again until its ack - so many rounds, no more. One lane's word that it
// got through keeps them all alive.
func TestASmallPacketIsCarriedByEveryLaneWhileTheLanesLose(t *testing.T) {
	q := &sender{}
	q.init()
	now := time.Now()
	q.armed(3, 0.5, now)
	q.enqueueUrgent(bytes.Repeat([]byte{7}, 300))
	piece := q.pull(0, 64, now)
	if len(piece) != 1 {
		t.Fatalf("%d pieces left, want the one small packet", len(piece))
	}
	sent := len(piece)
	for i, dt := 0, time.Millisecond; i < 2; i, dt = i+1, dt+time.Millisecond {
		for _, b := range q.pull(i+1, 64, now.Add(dt)) {
			if !bytes.Equal(b, piece[0]) {
				t.Fatalf("lane %d sent something else than the small packet", i+1)
			}
		}
		sent += 1
		if q.fastCopies != uint64(i+1) {
			t.Fatalf("%d copies after lane %d, want %d", q.fastCopies, i+1, i+1)
		}
	}
	// Round one is out on every lane: nothing goes before its time.
	if n := len(q.pull(0, 64, now.Add(20*time.Millisecond))) + len(q.pull(1, 64, now.Add(21*time.Millisecond))) + len(q.pull(2, 64, now.Add(22*time.Millisecond))); n != 0 {
		t.Fatalf("%d pieces went out before a round trip's half", n)
	}
	// A round trip's half without the ack: every lane once more, up to fastMaxRounds rounds.
	for round := 2; round <= fastMaxRounds+3; round++ {
		at := now.Add(time.Duration(round) * fastStepMin)
		for lane := 0; lane < 3; lane++ {
			n := len(q.pull(lane, 64, at.Add(time.Duration(lane)*time.Millisecond)))
			if round <= fastMaxRounds && n != 1 || round > fastMaxRounds && n != 0 {
				t.Fatalf("round %d, lane %d: %d pieces, want %d", round, lane, n, oneIf(round <= fastMaxRounds))
			}
			sent += n
		}
	}
	if sent != 3*fastMaxRounds {
		t.Fatalf("%d transmissions of one small packet, want %d", sent, 3*fastMaxRounds)
	}
	seq := binary.BigEndian.Uint32(piece[0][1:5])
	q.onAck(ackOf(seq), now.Add(time.Second))
	for lane := 0; lane < 3; lane++ {
		if q.lane[lane].unanswered != 0 || q.lane[lane].deliveredAt.IsZero() {
			t.Fatalf("lane %d still waits for %d answers after the small packet got through", lane, q.lane[lane].unanswered)
		}
	}
	if q.delivered != 1 || q.lane[0].sent != 1 {
		t.Fatalf("delivered %d, lane 0 credited with %d pieces sent: the copies count as neither", q.delivered, q.lane[0].sent)
	}
	if q.srtt != 0 {
		t.Fatalf("a round trip of %v was measured on a packet copied in %d rounds", q.srtt, fastMaxRounds)
	}
}

func oneIf(b bool) int {
	if b {
		return 1
	}
	return 0
}

// On lanes that lose nothing a small packet goes out once, and its round trip
// is measured all the same when the other lanes' copies left with it.
func TestASmallPacketGoesOutOnceOnLanesThatLoseNothing(t *testing.T) {
	q := &sender{}
	q.init()
	now := time.Now()
	q.armed(3, 0.01, now)
	q.lastPieceAt = now // traffic has been going: no pause behind it whose ramp to warm up for
	q.enqueueUrgent(bytes.Repeat([]byte{7}, 300))
	piece := q.pull(0, 64, now)
	if n := len(q.pull(1, 64, now.Add(time.Millisecond))) + len(q.pull(2, 64, now.Add(2*time.Millisecond))); n != 0 {
		t.Fatalf("%d copies went out on lanes that lose nothing", n)
	}
	seq := binary.BigEndian.Uint32(piece[0][1:5])
	q.onAck(ackOf(seq), now.Add(100*time.Millisecond))
	if q.srtt != 100*time.Millisecond {
		t.Fatalf("round trip measured as %v, want 100ms", q.srtt)
	}

	// The same with the copies, when the lanes report heavy loss: the ack credits every lane
	// and still measures the first round.
	q.armed(3, 0.6, now)
	q.enqueueUrgent(bytes.Repeat([]byte{8}, 300))
	piece = q.pull(0, 64, now.Add(time.Second))
	q.pull(1, 64, now.Add(time.Second+time.Millisecond))
	q.pull(2, 64, now.Add(time.Second+2*time.Millisecond))
	seq = binary.BigEndian.Uint32(piece[0][1:5])
	q.onAck(ackOf(seq), now.Add(time.Second+120*time.Millisecond))
	if q.srtt <= 100*time.Millisecond {
		t.Fatalf("the copied packet's round trip was not measured: srtt %v", q.srtt)
	}
	if q.lane[2].unanswered != 0 {
		t.Fatal("the lane whose copy may have got through was not kept alive")
	}
}

// A stream of small packets is not copied without end: so many a second.
func TestCopiesOfSmallPacketsAreBoundPerSecond(t *testing.T) {
	q := &sender{}
	q.init()
	now := time.Now()
	q.armed(2, 0.6, now)
	for i := 0; i < 40; i++ {
		q.enqueueUrgent(bytes.Repeat([]byte{9}, 200))
	}
	if n := len(q.pull(0, 64, now)); n != 40 {
		t.Fatalf("%d of 40 small packets left on lane 0", n)
	}
	if n := len(q.pull(1, 64, now.Add(time.Millisecond))); n != int(fastPerSecond) {
		t.Fatalf("%d copies on lane 1, want %d: the rest of the stream goes out once", n, int(fastPerSecond))
	}
}

// Traffic that follows a pause gets the SFU's ramp, when it drops the most:
// small packets are copied from the first one, before any lane has a loss to
// report, for fastWarm; then, with nothing lost, they are not - until a pause.
func TestASmallPacketIsCopiedFromTheFirstPieceAfterAPause(t *testing.T) {
	q := &sender{}
	q.init()
	now := time.Now()
	q.armed(2, 0, now) // the lanes have lost nothing, as far as they know
	// The first piece after the start is copied.
	q.enqueueUrgent(bytes.Repeat([]byte{6}, 200))
	first := q.pull(0, 64, now)
	if n := len(q.pull(1, 64, now.Add(time.Millisecond))); n != 1 {
		t.Fatalf("%d copies of the first small packet after the start, want 1", n)
	}
	if q.fastWarmUntil.Sub(now) != fastWarm {
		t.Fatalf("warm until %v after the first piece, want %v", q.fastWarmUntil.Sub(now), fastWarm)
	}
	q.onAck(ackOf(binary.BigEndian.Uint32(first[0][1:5])), now.Add(100*time.Millisecond))
	// Traffic keeps coming, no pause in it: the warm window runs out, and with nothing lost the copies stop.
	at := now
	for i, want := range []int{1, 0, 0} {
		at = at.Add(1500 * time.Millisecond)
		q.enqueueUrgent(bytes.Repeat([]byte{6}, 200))
		piece := q.pull(0, 64, at)
		if n := len(q.pull(1, 64, at.Add(time.Millisecond))); n != want {
			t.Fatalf("piece %d after %v: %d copies, want %d", i+1, at.Sub(now), n, want)
		}
		q.onAck(ackOf(binary.BigEndian.Uint32(piece[0][1:5])), at.Add(100*time.Millisecond))
	}
	// A pause of paceIdle: the SFU ramps again, and the next one is copied.
	after := at.Add(paceIdle + time.Second)
	q.enqueueUrgent(bytes.Repeat([]byte{6}, 200))
	q.pull(0, 64, after)
	if n := len(q.pull(1, 64, after.Add(time.Millisecond))); n != 1 {
		t.Fatalf("%d copies after a pause of %v, want 1", n, paceIdle)
	}
}
