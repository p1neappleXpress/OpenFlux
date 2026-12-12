package yandex

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// The gate lets two large events go at once and then paces them by bytes,
// small ones by count, whatever comes first.
func TestBoardsSendGate(t *testing.T) {
	oldRate, oldBPS := boardsRate, boardsBPS
	boardsRate, boardsBPS = boardsEventRate, boardsByteRate
	t.Cleanup(func() { boardsRate, boardsBPS = oldRate, oldBPS })

	big := boardsBatchBytes
	var g sendGate
	t0 := time.Unix(1000, 0)
	if d := g.delay(t0, big); d != 0 {
		t.Fatalf("the first large event waited %v", d)
	}
	g.take(big)
	if d := g.delay(t0, big); d != 0 {
		t.Fatalf("the second large event waited %v", d)
	}
	g.take(big)
	d := g.delay(t0, big)
	want := time.Duration(float64(boardsByteBurst-2*big) / boardsByteRate * float64(time.Second))
	if d < want-time.Millisecond || d > want+50*time.Millisecond {
		t.Fatalf("the third large event waits %v, want about %v (the rest of its bytes at %d B/s)", d, want, int(boardsByteRate))
	}
	if d2 := g.delay(t0.Add(d), big); d2 != 0 {
		t.Fatalf("after waiting %v the event still waits %v", d, d2)
	}
	g.take(big)

	// Small events run into the count.
	var s sendGate
	for i := 0; i < boardsEventBurst; i++ {
		if d := s.delay(t0, 100); d != 0 {
			t.Fatalf("small event %d of the burst waited %v", i, d)
		}
		s.take(100)
	}
	if d := s.delay(t0, 100); d < time.Second/boardsEventRate-time.Millisecond {
		t.Fatalf("after the burst a small event waits only %v, want %v", d, time.Second/boardsEventRate)
	}
	if d := s.delay(t0.Add(time.Second/boardsEventRate), 100); d != 0 {
		t.Fatalf("a small event still waits %v a full slot later", d)
	}

	// An event larger than the byte burst goes once the burst has refilled.
	var l sendGate
	l.take(boardsByteBurst)
	if d := l.delay(t0, 3*big); d != 0 {
		t.Fatalf("with the burst spent a large event goes at once")
	}
	if d := l.delay(t0.Add(time.Second), 3*big); d != 0 {
		t.Fatalf("a second later a %d-byte event still waits %v", 3*big, d)
	}
}

func TestBoardsSendGateHoldsBackAfterRateLimit(t *testing.T) {
	oldRate, oldBPS := boardsRate, boardsBPS
	boardsRate, boardsBPS = boardsEventRate, boardsByteRate
	t.Cleanup(func() { boardsRate, boardsBPS = oldRate, oldBPS })
	var g sendGate
	now := time.Now() // the pause is kept by the wall clock
	g.pause(500 * time.Millisecond)
	if d := g.delay(now, 100); d < 490*time.Millisecond {
		t.Fatalf("after RATE_LIMITED an event waits only %v", d)
	}
	if d := g.delay(now.Add(400*time.Millisecond), 100); d < 90*time.Millisecond {
		t.Fatalf("the pause is not kept: %v", d)
	}
	if d := g.delay(now.Add(501*time.Millisecond), 100); d != 0 {
		t.Fatalf("after the pause an event still waits %v", d)
	}
}

func dropTestObject(id, value string) map[string]interface{} {
	return map[string]interface{}{
		"_attributes_": map[string]interface{}{"id": id, "value": value, "creatorHash": "c", "parent": "DASHBOARD"},
		"mxGeometry":   []map[string]interface{}{{"_attributes_": map[string]interface{}{"x": "1"}}},
		"hash":         id,
	}
}

// A drop says which objects to delete, not what they carried - unless asked to.
func TestBoardsDropEntriesLeaveValuesOut(t *testing.T) {
	old := boardsDropValues
	t.Cleanup(func() { boardsDropValues = old })

	in := []map[string]interface{}{dropTestObject("a", "aGVsbG8="), dropTestObject("b", "dHdv")}
	boardsDropValues = false
	got := dropEntries(in)
	b, _ := json.Marshal(got)
	want := `[{"_attributes_":{"creatorHash":"c","id":"a","parent":"DASHBOARD"},"hash":"a","mxGeometry":[{"_attributes_":{"x":"1"}}]},` +
		`{"_attributes_":{"creatorHash":"c","id":"b","parent":"DASHBOARD"},"hash":"b","mxGeometry":[{"_attributes_":{"x":"1"}}]}]`
	if string(b) != want {
		t.Fatalf("without the values:\n got %s\nwant %s", b, want)
	}
	if v := in[0]["_attributes_"].(map[string]interface{})["value"]; v != "aGVsbG8=" {
		t.Fatalf("the object handed over was changed: %v", v)
	}

	boardsDropValues = true
	if got := dropEntries(in); len(got) != 2 || got[0]["_attributes_"].(map[string]interface{})["value"] != "aGVsbG8=" {
		t.Fatalf("with the values: %v", got)
	}
}

// One drop takes at most boardsDropChunk objects, or as many whole ones as
// hold boardsDropBytes of value.
func TestBoardsTakeDropChunk(t *testing.T) {
	chunk, size := boardsDropChunk, boardsDropBytes
	t.Cleanup(func() { boardsDropChunk, boardsDropBytes = chunk, size })
	boardsDropChunk, boardsDropBytes = 10, 1000

	var pending []map[string]interface{}
	for i := 0; i < 25; i++ {
		pending = append(pending, dropTestObject(string(rune('a'+i)), "x"))
	}
	if c := takeDropChunk(&pending); len(c) != 10 || len(pending) != 15 {
		t.Fatalf("small objects: chunk %d, left %d; want 10 and 15", len(c), len(pending))
	}

	pending = nil
	for i := 0; i < 25; i++ {
		pending = append(pending, dropTestObject(string(rune('a'+i)), string(make([]byte, 300))))
	}
	if c := takeDropChunk(&pending); len(c) != 4 || len(pending) != 21 {
		t.Fatalf("300 bytes of value each: chunk %d, left %d; want 4 (1200 > 1000 only once the fourth is in) and 21", len(c), len(pending))
	}
	pending = []map[string]interface{}{dropTestObject("one", string(make([]byte, 5000))), dropTestObject("two", "x")}
	if c := takeDropChunk(&pending); len(c) != 1 || len(pending) != 1 {
		t.Fatalf("an object over boardsDropBytes: chunk %d, left %d; want 1 and 1", len(c), len(pending))
	}
	if c := takeDropChunk(&pending); len(c) != 1 || len(pending) != 0 {
		t.Fatalf("the last object: chunk %d, left %d", len(c), len(pending))
	}
}

// The board's answer to an event is read off "43<id>[reply]": taken, or
// refused - with RATE_LIMITED marking what may go again.
func TestBoardsHandleAck(t *testing.T) {
	tr := NewBoardsTransport("https://boards.yandex.ru/whiteboard/?hash=abc", transport.DefaultConfig())
	sess := &boardsSession{answers: make(chan acked, 8), watched: map[int64]string{}}

	tr.handleAck(sess, []byte(`437[{"result":true,"canonicalValues":[]}]`))
	a := nextAnswer(t, sess)
	if a.id != 7 || a.reply.failed {
		t.Fatalf("taken: %+v", a)
	}
	tr.handleAck(sess, []byte(`431234[{"error":{"code":429,"securityCode":"RATE_LIMITED","description":"slow down"}}]`))
	a = <-sess.answers
	if a.id != 1234 || !a.reply.failed || !a.reply.limited || a.reply.code != 429 || a.reply.detail != "slow down" {
		t.Fatalf("rate limited: %+v", a)
	}
	tr.handleAck(sess, []byte(`438[{"error":{"code":413,"description":"too long"}}]`))
	a = <-sess.answers
	if a.id != 8 || !a.reply.failed || a.reply.limited {
		t.Fatalf("refused: %+v", a)
	}
	// An answer that is not an object is a taken event, as far as we know.
	tr.handleAck(sess, []byte(`439["ok"]`))
	a = <-sess.answers
	if a.id != 9 || a.reply.failed {
		t.Fatalf("a bare answer: %+v", a)
	}

	// What is not an answer does not reach anyone.
	for _, raw := range []string{`43[{"result":true}]`, `431`, `431{}`, `43x[1]`, `431[`} {
		tr.handleAck(sess, []byte(raw))
	}
	if len(sess.answers) != 0 {
		t.Fatalf("a malformed answer got through: %+v", <-sess.answers)
	}

	// The answer to a watched event is only logged.
	sess.watch(50, "drop-objects")
	tr.handleAck(sess, []byte(`4350[{"error":{"code":400}}]`))
	if len(sess.answers) != 0 {
		t.Fatalf("the answer to a drop reached the writer: %+v", <-sess.answers)
	}
	sess.watchMu.Lock()
	n := len(sess.watched)
	sess.watchMu.Unlock()
	if n != 0 {
		t.Fatalf("%d watched events left after their answers", n)
	}
}

func boardPacketIs(p []byte, i, size int) bool { return bytes.Equal(p, boardPacket(i, size)) }

// nextAnswer waits for the board's answer the read loop handed over.
func nextAnswer(t *testing.T, sess *boardsSession) acked {
	t.Helper()
	select {
	case a := <-sess.answers:
		return a
	case <-time.After(2 * time.Second):
		t.Fatalf("no answer was handed over")
		return acked{}
	}
}

// Through a board that behaves: every packet arrives, in order, every event
// is answered, and the guest that got the packets deletes the objects without
// sending their text back.
func TestBoardsRelayOverAFakeBoard(t *testing.T) {
	board := newFakeBoard(t)
	old := boardsDropValues
	boardsDropValues = false
	t.Cleanup(func() { boardsDropValues = old })
	a, b := onFakeBoard(t, board, 400), onFakeBoard(t, board, 400)
	got := make(chan []byte, 1024)
	b.Receive(func(p []byte) { got <- append([]byte(nil), p...) })
	waitBoardsConnected(t, a, b)

	const n = 40
	for i := 0; i < n; i++ {
		if err := a.Send(boardPacket(i, 300)); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	for i := 0; i < n; i++ {
		if p := nextBoardPacket(t, got); !boardPacketIs(p, i, 300) {
			t.Fatalf("packet %d of %d did not come through as sent (%d bytes)", i, n, len(p))
		}
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		modified, dropped, withValue, events := board.counts()
		if modified == n && dropped == n {
			if withValue != 0 {
				t.Fatalf("%d of the deleted objects went back with their text", withValue)
			}
			if events == 0 {
				t.Fatalf("no drop-objects came")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("modified %d, dropped %d (with value %d) in %d events; want %d, %d, 0", modified, dropped, withValue, events, n, n)
		}
	}
}

// What the board answers RATE_LIMITED goes again, and so gets through.
func TestBoardsSendsAgainWhatTheBoardRateLimits(t *testing.T) {
	board := newFakeBoard(t)
	board.limitEvery = 3
	quickBoards(t, 200*time.Millisecond, 2*time.Second, 20*time.Millisecond, 6, 3)
	a, b := onFakeBoard(t, board, 300), onFakeBoard(t, board, 300)
	got := make(chan []byte, 1024)
	b.Receive(func(p []byte) { got <- append([]byte(nil), p...) })
	waitBoardsConnected(t, a, b)

	const n = 21
	for i := 0; i < n; i++ {
		if err := a.Send(boardPacket(i, 200)); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	// Every third event is not taken the first time and goes out again.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if modified, _, _, _ := board.counts(); modified >= n+n/3 {
			break
		}
		if time.Now().After(deadline) {
			modified, _, _, _ := board.counts()
			t.Fatalf("the board saw %d events; want %d (%d packets, %d of them sent again)", modified, n+n/3, n, n/3)
		}
	}
	seen := map[int]bool{}
	for len(seen) < n {
		p := nextBoardPacket(t, got)
		i := -1
		for j := 0; j < n; j++ {
			if boardPacketIs(p, j, 200) {
				i = j
			}
		}
		if i < 0 {
			t.Fatalf("a packet that was never sent came through (%d bytes)", len(p))
		}
		seen[i] = true
	}
}

// A board that never answers is carried over as before: nothing waits for an
// answer, nothing is sent twice.
func TestBoardsCarriesOnWhenTheBoardNeverAnswers(t *testing.T) {
	board := newFakeBoard(t)
	board.silent = true
	quickBoards(t, 200*time.Millisecond, 300*time.Millisecond, 20*time.Millisecond, 6, 3)
	a, b := onFakeBoard(t, board, 300), onFakeBoard(t, board, 300)
	got := make(chan []byte, 1024)
	b.Receive(func(p []byte) { got <- append([]byte(nil), p...) })
	waitBoardsConnected(t, a, b)

	const n = 60 // more than two windows full
	for i := 0; i < n; i++ {
		if err := a.Send(boardPacket(i, 200)); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	for i := 0; i < n; i++ {
		if p := nextBoardPacket(t, got); !boardPacketIs(p, i, 200) {
			t.Fatalf("packet %d of %d did not come through in order (%d bytes)", i, n, len(p))
		}
	}
	if modified, _, _, _ := board.counts(); modified != n {
		t.Fatalf("the board saw %d events for %d packets", modified, n)
	}
}

// What the board stops answering is written again, as many times as allowed.
func TestBoardsSendsAgainWhatTheBoardStopsAnswering(t *testing.T) {
	board := newFakeBoard(t)
	board.deafAfter = 10
	quickBoards(t, 150*time.Millisecond, 2*time.Second, 20*time.Millisecond, 6, 1)
	a, b := onFakeBoard(t, board, 300), onFakeBoard(t, board, 300)
	got := make(chan []byte, 1024)
	b.Receive(func(p []byte) { got <- append([]byte(nil), p...) })
	waitBoardsConnected(t, a, b)

	const n = 20
	for i := 0; i < n; i++ {
		if err := a.Send(boardPacket(i, 200)); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	// The first board.deafAfter events are answered; the others are written
	// twice: the event, and one try again.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if modified, _, _, _ := board.counts(); modified >= n+board.deafAfter {
			break
		}
		if time.Now().After(deadline) {
			modified, _, _, _ := board.counts()
			t.Fatalf("the board saw %d events; want %d (%d packets, %d of them once more)", modified, n+board.deafAfter, n, n-board.deafAfter)
		}
	}
	time.Sleep(100 * time.Millisecond)
	times := map[int]int{}
	for len(got) > 0 {
		p := <-got
		i := -1
		for j := 0; j < n; j++ {
			if boardPacketIs(p, j, 200) {
				i = j
			}
		}
		if i < 0 {
			t.Fatalf("a packet that was never sent came through (%d bytes)", len(p))
		}
		times[i]++
	}
	for i := 0; i < n; i++ {
		want := 1
		if i >= board.deafAfter {
			want = 2
		}
		if times[i] != want {
			t.Fatalf("packet %d came through %d times, want %d", i, times[i], want)
		}
	}
	if modified, _, _, _ := board.counts(); modified != n+n-board.deafAfter {
		t.Fatalf("the board saw %d events; want %d", modified, n+n-board.deafAfter)
	}
}

// What the board refuses for good is let go: TCP sends it again, the board is
// not asked twice.
func TestBoardsLetsGoWhatTheBoardRefusesForGood(t *testing.T) {
	board := newFakeBoard(t)
	board.refuseOver = 300 // a packet of 200 bytes is 268 characters of base64
	quickBoards(t, 200*time.Millisecond, 2*time.Second, 20*time.Millisecond, 6, 3)
	a, b := onFakeBoard(t, board, 300), onFakeBoard(t, board, 300)
	got := make(chan []byte, 1024)
	b.Receive(func(p []byte) { got <- append([]byte(nil), p...) })
	waitBoardsConnected(t, a, b)

	var small []int
	for i := 0; i < 12; i++ {
		size := 200
		if i%4 == 3 {
			size = 400
		} else {
			small = append(small, i)
		}
		if err := a.Send(boardPacket(i, size)); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	for _, i := range small {
		if p := nextBoardPacket(t, got); !boardPacketIs(p, i, 200) {
			t.Fatalf("expected packet %d, got %d bytes", i, len(p))
		}
	}
	time.Sleep(300 * time.Millisecond)
	if len(got) != 0 {
		t.Fatalf("%d packets came through that the board refused", len(got))
	}
	if modified, _, _, _ := board.counts(); modified != 12 {
		t.Fatalf("the board saw %d events; want 12: a refused event is not sent again", modified)
	}
}
