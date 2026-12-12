package cupsonline

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// ---- the text channel (code.go) ----

// The patch is what the web client's library makes and the live server
// applied (09.12.2026): the header, the text removed, the text added, with
// the text as encodeURI gives it and the spaces put back.
func TestPatchReplaceIsTheEditorsPatchText(t *testing.T) {
	for _, c := range []struct{ old, new, want string }{
		{"", "ab\ncd\n", "@@ -0,0 +1,6 @@\n+ab%0Acd%0A\n"},
		{"ab", "", "@@ -1,2 +0,0 @@\n-ab\n"},
		{"x", "yz", "@@ -1 +1,2 @@\n-x\n+yz\n"},
		{"x", "", "@@ -1 +0,0 @@\n-x\n"},
		{"", "x", "@@ -0,0 +1 @@\n+x\n"},
		{"hello world\n", "hello ~ <\n", "@@ -1,12 +1,10 @@\n-hello world%0A\n+hello ~ %3C%0A\n"},
		{"a b+c/d=e", "a b+c/d=e", "@@ -1,9 +1,9 @@\n-a b+c/d=e\n+a b+c/d=e\n"},
	} {
		if got := patchReplace(c.old, c.new); got != c.want {
			t.Fatalf("patch %q -> %q:\n got %q\nwant %q", c.old, c.new, got, c.want)
		}
	}
}

// The room text carries the message and a number that tells the node's own
// echoes; any other text is not ours.
func TestRoomTextCarriesTheMessage(t *testing.T) {
	blob := []byte("the message")
	text := encodeCode(7, blob)
	if !strings.HasPrefix(text, "OFX1 7\n") {
		t.Fatalf("text does not begin with the marker and the number: %q", text[:12])
	}
	got, seq, ok := decodeCode(text)
	if !ok || seq != 7 || !bytes.Equal(got, blob) {
		t.Fatalf("decoded back %q, %d, %v", got, seq, ok)
	}
	long := make([]byte, 3*codeLineChars*3/4+50)
	for i := range long {
		long[i] = byte(i)
	}
	got, _, ok = decodeCode(encodeCode(1, long))
	if !ok || !bytes.Equal(got, long) || strings.Contains(encodeCode(1, long), base64.StdEncoding.EncodeToString(long)[:codeLineChars+1]) {
		t.Fatalf("a long message is cut into lines and comes back whole: ok=%v, %d bytes", ok, len(got))
	}
	for _, other := range []string{"", "print('hi')\n", "OFX1 x\nQUJD", "OFX2 1\nQUJD", "OFX1 1\nnot base64!"} {
		if _, _, ok := decodeCode(other); ok {
			t.Fatalf("%q is taken for ours", other)
		}
	}
}

// What a call carries is cut for the server's limit on a client message:
// the patch names the text replaced and the new one, so the largest call of
// all is two full texts.
func TestACallOfTheTextChannelStaysUnderTheLimit(t *testing.T) {
	rooms := wssForTest(2)
	lane := &codeLane{tx: rooms[0], rx: rooms[1]}
	// What the stripe hands over when the far end is behind: its ack, then
	// a piece of the full size, then nothing until there is more.
	full := make([]byte, codeStripeOptions.PieceBytes)
	for i := range full {
		full[i] = byte('A' + i%26)
	}
	hand := func(calls *int) func(int) [][]byte {
		return func(int) [][]byte {
			*calls++
			switch *calls {
			case 1:
				return [][]byte{{0, 0, 0, 1, 0, 0, 0, 2, 0xff, 0xff}}
			case 2:
				return [][]byte{full}
			}
			return nil
		}
	}
	const ack = entryBytes + 10 // the ack's entry: its length, its flags, ten bytes
	calls, cuts := 0, uint32(0)
	blob, held := takeCodeBlob(hand(&calls), codeHeld{}, codePieceBytes)
	if len(blob) != ack+entryBytes+codeStripeOptions.PieceBytes || held.data != nil {
		t.Fatalf("a call carries %d bytes, the ack and a full piece are %d; held %d", len(blob), ack+entryBytes+codeStripeOptions.PieceBytes, len(held.data))
	}
	msg, err := codeCallJSON(123456, "shared_editor_change_code", map[string]interface{}{
		"diff": patchReplace(encodeCode(1, blob), encodeCode(2, blob)), "room": lane.tx.roomUUID, "user": lane.tx.auth().userUUID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(msg) > codeRPCMax-2048 {
		t.Fatalf("the largest call is %d bytes: over the server's %d, or too close to it", len(msg), codeRPCMax)
	}
	// One byte short of the room for the whole piece: the call is full all
	// the same, the piece is cut, and its rest opens the next call with the
	// cut's number.
	calls, cuts = 0, codeCuts.Load()
	limit := ack + entryBytes + codeStripeOptions.PieceBytes - 1
	blob, held = takeCodeBlob(hand(&calls), codeHeld{}, limit)
	rest := codeStripeOptions.PieceBytes - (limit - ack - entryBytes - cutIDBytes)
	if len(blob) != limit || len(held.data) != rest || held.flags != pieceTail || held.id != uint16(cuts+1) || codeCuts.Load() != cuts+1 {
		t.Fatalf("piece cut: carried %d of %d bytes, held %d (want %d), flags %d, number %d of %d",
			len(blob), limit, len(held.data), rest, held.flags, held.id, codeCuts.Load())
	}
	calls = 0
	next, after := takeCodeBlob(hand(&calls), held, codePieceBytes)
	// The rest opens the call; behind it go the stripe's ack and a full piece.
	whole := entryBytes + cutIDBytes + len(held.data) + ack + entryBytes + codeStripeOptions.PieceBytes
	if len(next) != whole || after.data != nil {
		t.Fatalf("the rest does not open the next call: %d bytes, want %d, then held %d", len(next), whole, len(after.data))
	}
	// With less room than a cut is worth, the piece waits whole.
	calls, cuts = 0, codeCuts.Load()
	blob, held = takeCodeBlob(hand(&calls), codeHeld{}, ack+codeCutMin-1)
	if len(blob) != ack || len(held.data) != codeStripeOptions.PieceBytes || held.flags != 0 || codeCuts.Load() != cuts {
		t.Fatalf("no room for the piece: carried %d bytes, held %d (flags %d), %d cuts", len(blob), len(held.data), held.flags, cuts)
	}
}

// entry is one entry of a message as takeCodeBlob makes it.
func entry(flags byte, id uint16, data ...byte) []byte {
	e := []byte{byte(len(data) >> 8), byte(len(data)), flags}
	if flags != 0 {
		e = append(e, byte(id>>8), byte(id))
	}
	return append(e, data...)
}

// A message is filled by cutting the piece that does not fit, and the far
// side joins the parts; a part whose other part never came is dropped, as the
// stripe sends the piece again - and the rest of a piece is not taken for the
// rest of the piece before it.
func TestACutPieceComesOutWholeAndStalePartsAreDropped(t *testing.T) {
	const piece = 9000 // a frame of the tunnel: three do not fit a call, two leave a quarter empty
	pieces := make([][]byte, 7)
	for i := range pieces {
		pieces[i] = bytes.Repeat([]byte{byte('a' + i)}, piece)
	}
	k := 0
	src := func(int) [][]byte {
		if k >= len(pieces) {
			return nil
		}
		k++
		return [][]byte{pieces[k-1]}
	}
	ws := wssForTest(1)[0]
	ws.stats = &channelStats{roomUUID: ws.roomUUID}
	var got [][]byte
	ws.onData = func(b []byte) { got = append(got, bytes.Clone(b)) }
	var held codeHeld
	calls, first, before := 0, 0, codeCuts.Load()
	for k < len(pieces) || held.data != nil {
		blob, next := takeCodeBlob(src, held, codePieceBytes)
		held = next
		more := k < len(pieces) || held.data != nil
		// Filled, or short by less than what a cut is worth: the stripe's
		// pieces are 9000 here and no cut of them starts in the last 2048.
		if more && len(blob) < codePieceBytes-codeCutMin-16 {
			t.Fatalf("call %d carries %d bytes with more to come: not filled", calls, len(blob))
		}
		if calls == 0 {
			first = len(blob)
		}
		ws.readPieces(blob)
		calls++
	}
	cuts := codeCuts.Load() - before
	if calls != 3 || first != codePieceBytes || cuts == 0 {
		t.Fatalf("%d calls, the first of %d bytes, %d cuts: 7 pieces of 9000 are 63000 bytes, three calls of 23000 with the first full", calls, first, cuts)
	}
	if len(got) != len(pieces) {
		t.Fatalf("%d pieces came out of %d", len(got), len(pieces))
	}
	for i, p := range pieces {
		if !bytes.Equal(got[i], p) {
			t.Fatalf("piece %d came out different: %d bytes, first %#x", i, len(got[i]), got[i][0])
		}
	}
	// The rest of a cut whose first part never came is nothing, and so is
	// the rest of another cut while a first part waits. A whole piece after
	// it: the stripe sent the cut one again, and the first part that waited
	// is of the try it gave up on. The first part of another cut takes the
	// place of the one that waited: its rest is nothing either.
	ws.readPieces(entry(pieceTail, 7, 'l', 'm', 'n'))
	ws.readPieces(entry(pieceHead, 5, 'p', 'q', 'r'))
	ws.readPieces(entry(pieceTail, 7, 'u', 'v', 'w'))
	ws.readPieces(entry(0, 0, 'x', 'y', 'z'))
	ws.readPieces(entry(pieceHead, 6, 'm', 'n'))
	ws.readPieces(entry(pieceTail, 7, 'o', 'p'))
	ws.readPieces(entry(pieceTail, 6, 'o'))
	ws.readPieces(entry(pieceHead, 8, 't', 'u'))
	ws.readPieces(entry(pieceTail, 8, 'v'))
	if len(got) != len(pieces)+3 || string(got[len(got)-3]) != "xyz" || string(got[len(got)-2]) != "mno" || string(got[len(got)-1]) != "tuv" {
		t.Fatalf("stale parts: %d pieces now, the last three %q, %q, %q", len(got), got[len(got)-3], got[len(got)-2], got[len(got)-1])
	}
	// The parts of one cut, in two messages, with the number to tell them.
	ws.readPieces(entry(pieceHead, 9, 'a', 'b'))
	ws.readPieces(entry(pieceTail, 9, 'c'))
	if string(got[len(got)-1]) != "abc" {
		t.Fatalf("a cut piece does not come out whole: %q", got[len(got)-1])
	}
}

// wssForTest is rooms joined to the fake of the running test, with ids and
// users of the length the live server gives.
func wssForTest(n int) []*cupsWS {
	wss := make([]*cupsWS, n)
	for i := range wss {
		wss[i] = &cupsWS{roomUUID: fmt.Sprintf("%08x-0000-4000-8000-00000000000%d", i, i%10)}
		wss[i].authPtr.Store(&cupsAuth{userUUID: fmt.Sprintf("%08x-0000-4000-8000-00000000000%d", i+1, (i+1)%10)})
	}
	return wss
}

// startTextPair brings up an exit that creates rooms of the text channel and
// a client that joins with the list, as the live server takes them: no client
// message over its limit.
func startTextPair(t *testing.T, cfg CupsonlineConfig) (exit, client *peer, fake *fakeCups) {
	t.Helper()
	return startTextPairRooms(t, cfg, 4)
}

// startTextPairRooms is startTextPair with a say in the number of rooms: two
// make one lane, which a test of one writer's doings wants.
func startTextPairRooms(t *testing.T, cfg CupsonlineConfig, rooms int) (exit, client *peer, fake *fakeCups) {
	t.Helper()
	fake = newLiveCups(t)
	fake.maxFrame = codeRPCMax
	t.Setenv("CUPS_STRIPE", "1") // newFakeCups turns the stripe off for the old wire's tests
	t.Setenv("CUPS_CODE", "1")
	cfg.NumRooms = max(cfg.NumRooms, rooms)
	exit = mustStart(t, "", false, cfg)
	list := exit.RoomList()
	if _, _, text := parseRoomsText(list); !text {
		t.Fatalf("the exit's list is not in the text format")
	}
	client = mustStart(t, list, true, cfg)
	waitFor(t, 10*time.Second, "all rooms up on both sides", func() bool {
		return allConnected(exit) && allConnected(client)
	})
	return exit, client, fake
}

func bigFrame(t *testing.T, i int, n int) []byte {
	t.Helper()
	r := rand.New(rand.NewPCG(uint64(i), 1))
	p := make([]byte, 4+n)
	p[0], p[1], p[2], p[3] = byte(i>>24), byte(i>>16), byte(i>>8), byte(i)
	for j := 4; j < len(p); j++ {
		p[j] = byte(r.IntN(256))
	}
	return p
}

func framesAlike(a, b []byte) bool { return bytes.Equal(a, b) }

// Through the fake as the live server is, a stripe over the text channel
// carries frames of several calls each, both ways at once, whole and in
// order; every call stays under the server's limit and the rooms' versions
// grow by one per call.
func TestTextRoomsCarryBothWays(t *testing.T) {
	exit, client, fake := startTextPair(t, fastConfig())
	drain(exit)
	drain(client)

	const frames = 6
	down := make([][]byte, frames)
	up := make([][]byte, frames)
	for i := range down {
		down[i] = bigFrame(t, i, 36000+i*3000) // two or three calls each; a frame is at most 65535 bytes
		up[i] = bigFrame(t, 100+i, 20000+i*4000)
	}
	go func() {
		for _, f := range down {
			_ = exit.Send(f)
		}
	}()
	go func() {
		for _, f := range up {
			_ = client.Send(f)
		}
	}()
	for i := range up {
		got := next(t, exit)
		if !framesAlike(got, up[i]) {
			t.Fatalf("frame %d up: %d bytes, not what was sent (%d)", i, len(got), len(up[i]))
		}
	}
	for i := range down {
		got := next(t, client)
		if !framesAlike(got, down[i]) {
			t.Fatalf("frame %d down: %d bytes, not what was sent (%d)", i, len(got), len(down[i]))
		}
	}
	fake.mu.Lock()
	calls, relayed, versions := fake.codeCalls, fake.codeRelayed, len(fake.versions)
	fake.mu.Unlock()
	if calls == 0 || relayed == 0 {
		t.Fatalf("no text changes came through: %d calls, %d relayed", calls, relayed)
	}
	if calls != relayed {
		t.Fatalf("%d calls, %d relayed: a call was lost that nothing asked for", calls, relayed)
	}
	t.Logf("%d calls over %d rooms, all relayed", calls, versions)
	// The rooms the client writes were never written by the exit, and the
	// other way round: a patch by the wrong writer would not apply.
	for i, ws := range exit.wss {
		if ws.writer != (i%2 == 0) {
			t.Fatalf("exit room %d: writer %v", i, ws.writer)
		}
	}
	for i, ws := range client.wss {
		if ws.writer != (i%2 == 1) {
			t.Fatalf("client room %d: writer %v", i, ws.writer)
		}
	}
}

// A piece the server did not relay (the call answered, the publication
// lost) is sent again by the stripe, and the stream comes out whole.
func TestTextRoomsSurviveACallThatWasNotRelayed(t *testing.T) {
	exit, client, fake := startTextPair(t, fastConfig())
	fake.locked(func() { fake.codeEvery = 3 })
	drain(client)
	want := [][]byte{bigFrame(t, 1, 40000), bigFrame(t, 2, 60000), bigFrame(t, 3, 30000)} // as they are, or piece by piece
	for _, f := range want {
		if err := exit.Send(f); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	expectSet(t, client, want)
}

// Somebody else wrote the room (a person typing in the editor): the next
// patch does not apply, the writer asks for the text and goes on from there.
func TestTextRoomsGoOnAfterSomebodyElseWroteTheRoom(t *testing.T) {
	exit, client, fake := startTextPair(t, fastConfig())
	drain(client)
	if err := exit.Send(bigFrame(t, 1, 20000)); err != nil {
		t.Fatalf("send: %v", err)
	}
	next(t, client)
	fake.locked(func() {
		fake.codes[exit.wss[0].roomUUID] = "print('somebody typing')\n"
		fake.versions[exit.wss[0].roomUUID]++
	})
	want := [][]byte{bigFrame(t, 2, 50000), bigFrame(t, 3, 60000)}
	for _, f := range want {
		if err := exit.Send(f); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	expectSet(t, client, want)
}

// A node of the text channel keeps to the server's bucket: with a budget its
// rooms ask no more than the fake takes from one address and go on being
// served; without one they spend the address's minute in a moment and are
// refused.
func TestTextRoomsKeepToTheAddressBucket(t *testing.T) {
	for _, paced := range []bool{true, false} {
		t.Run(fmt.Sprintf("paced=%v", paced), func(t *testing.T) {
			fake := newLiveCups(t)
			fake.maxFrame = codeRPCMax
			t.Setenv("CUPS_STRIPE", "1")
			t.Setenv("CUPS_CODE", "1")
			cfg := fastConfig()
			cfg.NumRooms = 4
			if paced {
				t.Setenv("CUPS_CODE_RATE", "40")
				t.Setenv("CUPS_CODE_BURST", "10")
				cfg.RPCRate = 0 // the node keeps a budget (newCodeBudget)
			}
			fake.locked(func() { fake.quota = 800 }) // a minute's requests of one address
			exit := mustStart(t, "", false, cfg)
			client := mustStart(t, exit.RoomList(), true, cfg)
			waitFor(t, 10*time.Second, "all rooms up on both sides", func() bool {
				return allConnected(exit) && allConnected(client)
			})
			drain(client)
			stop := make(chan struct{})
			defer close(stop)
			go func() {
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					if exit.Send(bigFrame(t, i, 5000)) != nil {
						return
					}
				}
			}()
			got := 0
			for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline) && got < 60; got++ {
				next(t, client)
			}
			if got < 60 {
				t.Fatalf("only %d frames came through", got)
			}
			if paced {
				// The rooms ask on at the budget's rate for a while, well past
				// what the two nodes took at once, and are still served.
				time.Sleep(1500 * time.Millisecond)
				for i := 0; i < 5; i++ {
					next(t, client)
				}
			} else {
				waitFor(t, 8*time.Second, "the address refused", func() bool { return fake.refused() > 0 })
			}
			if n := fake.refused(); (n == 0) != paced {
				t.Fatalf("paced=%v: the fake refused %d requests", paced, n)
			}
		})
	}
}

// An idle room spends nothing: a turn on the budget is asked for only once
// there is a call to make, so the stock is still there when data comes. (A
// turn taken on every idle poll, twenty a second in each writing room, spent
// the stock in seven seconds without a request sent, 09.12.2026.)
func TestTextRoomsIdleTurnsSpendNoRequest(t *testing.T) {
	t.Setenv("CUPS_STRIPE", "1")
	t.Setenv("CUPS_CODE", "1")
	t.Setenv("CUPS_CODE_RATE", "5")
	t.Setenv("CUPS_CODE_BURST", "10")
	cfg := fastConfig()
	cfg.RPCRate = 0
	exit := mustStart(t, "", false, cfg)
	client := mustStart(t, exit.RoomList(), true, cfg)
	waitFor(t, 10*time.Second, "all rooms up on both sides", func() bool {
		return allConnected(exit) && allConnected(client)
	})
	time.Sleep(700 * time.Millisecond)
	for name, p := range map[string]*peer{"exit": exit, "client": client} {
		p.budget.mu.Lock()
		tokens := p.budget.tokens
		p.budget.mu.Unlock()
		if tokens < 9 {
			t.Fatalf("%s has %.1f of its 10 requests left after an idle second: an idle turn spent some", name, tokens)
		}
	}
}

// Small messages that come close together go in one call: a lone packet is
// given its moment to grow before it costs a request.
func TestSmallMessagesOfTheTextChannelGrowIntoOneCall(t *testing.T) {
	cfg := fastConfig()
	cfg.NumRooms = 2 // one writer on each side: nothing can go by another room
	exit, client, fake := startTextPairRooms(t, cfg, 2)
	old := codeLingerStocked
	codeLingerStocked = 300 * time.Millisecond
	defer func() { codeLingerStocked = old }()
	drain(client)
	want := [][]byte{bigFrame(t, 1, 100), bigFrame(t, 2, 100), bigFrame(t, 3, 100)}
	fake.locked(func() { fake.codeData = 0 })
	for i, f := range want {
		if i == 1 {
			time.Sleep(100 * time.Millisecond)
		}
		if err := exit.Send(f); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	expectSet(t, client, want)
	fake.mu.Lock()
	calls := fake.codeData
	fake.mu.Unlock()
	if calls != 1 {
		t.Fatalf("three packets a tenth of a second apart took %d calls, want the one they grew into", calls)
	}
}

// The budget of the text channel: a stock to take at once, then the rate; a
// refusal empties it, pauses every room for the same while, asks slower, and
// creeps back to the rate a minute later.
func TestTheTextChannelBudgetSpendsAStockThenKeepsToARate(t *testing.T) {
	t.Setenv("CUPS_CODE_RATE", "100")
	t.Setenv("CUPS_CODE_BURST", "10")
	b := newCodeBudget(0)
	if b.rateNow() != 100 || b.cap != 10 {
		t.Fatalf("rate %v, stock %v", b.rateNow(), b.cap)
	}
	for i := 0; i < 10; i++ {
		if d := b.delay(); d != 0 {
			t.Fatalf("call %d of the stock waited %v", i, d)
		}
	}
	if d := b.delay(); d < 5*time.Millisecond || d > 15*time.Millisecond {
		t.Fatalf("after the stock a call waits %v, not one request's turn (10 ms)", d)
	}
	now := time.Now()
	wait := b.refused(now)
	if wait < 1400*time.Millisecond || wait > codeRefusePause {
		t.Fatalf("after a refusal the rooms wait %v, not %v", wait, codeRefusePause)
	}
	if rate := b.rateNow(); math.Abs(rate-85) > 1e-9 {
		t.Fatalf("after a refusal the rate is %v, not 85", rate)
	}
	b.mu.Lock()
	nothingAccrues := b.at.Equal(b.pauseTill) && b.tokens == 0
	b.pauseTill, b.at = time.Time{}, time.Now().Add(-3*time.Second)
	b.lastRefusal = time.Now().Add(-rpcPauseReset - time.Second)
	b.mu.Unlock()
	if !nothingAccrues {
		t.Fatal("requests accrued while the rooms wait out a refusal")
	}
	if d := b.delay(); d != 0 {
		t.Fatalf("a minute after the refusal a call still waits %v", d)
	}
	if rate := b.rateNow(); rate < 93 || rate > 94 {
		t.Fatalf("a minute after the refusal the rate is %v, not back up by a tenth (93.5)", rate)
	}
	// Down to half of the rate, and no further.
	for i := 0; i < 10; i++ {
		b.refused(time.Now().Add(time.Duration(i+2) * 2 * time.Second))
	}
	if rate := b.rateNow(); math.Abs(rate-50) > 1e-9 {
		t.Fatalf("after many refusals the rate is %v, not half of 100", rate)
	}
	if newCodeBudget(-1) != nil {
		t.Fatal("a node set to no limit got a budget")
	}
	// A quarter of the stock in hand still counts as stocked: a transfer
	// that begins then runs at the rooms' speed.
	b.mu.Lock()
	b.tokens = 2.5
	b.mu.Unlock()
	stocked := b.stocked() // takes the lock itself
	b.mu.Lock()
	b.tokens = 2.49
	b.mu.Unlock()
	spent := b.stocked()
	if !stocked || spent {
		t.Fatalf("stocked at a quarter of the stock: %v, just under: %v", stocked, spent)
	}
}

// A writer that does not keep a budget (tests, RPCRate below zero) still
// takes a refusal as the address's: waits, and goes on writing into the text
// as it was - without asking for it first, which the server would refuse too.
func TestTextRoomsGoOnAfterARefusal(t *testing.T) {
	exit, client, fake := startTextPair(t, fastConfig())
	fake.locked(func() { fake.codeRefuseEvery = 4 })
	drain(client)
	want := [][]byte{bigFrame(t, 1, 40000), bigFrame(t, 2, 50000), bigFrame(t, 3, 60000), bigFrame(t, 4, 60000)}
	for _, f := range want {
		if err := exit.Send(f); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	expectSet(t, client, want)
	if n := fake.refused(); n == 0 {
		t.Fatal("the fake refused nothing: the test tried nothing")
	}
	if exit.wss[0].stats.dropped.Load() == 0 {
		t.Fatal("a refused call is not counted as a drop")
	}
}

// With a budget the text channel is a paced carrier, and the tunnel is told
// to keep the rooms' own speed in flight - the same window whether or not a
// stock of calls is in hand, since the tunnel never lowers it on a live
// connection. Without a budget it keeps the buffers of a fast path.
func TestTextRoomsTellTheTunnelWhatToKeepInFlight(t *testing.T) {
	exit, _, _ := startTextPair(t, fastConfig())
	if got := exit.InflightBytes(); got != 0 {
		t.Fatalf("without a budget the window hint is %d, want none", got)
	}
	cfg := fastConfig()
	cfg.RPCRate = 0
	paced := mustStart(t, "", false, cfg)
	for _, tokens := range []float64{300, 1} {
		b := paced.budget
		b.mu.Lock()
		b.tokens = tokens
		b.mu.Unlock()
		if got := paced.InflightBytes(); got != codeBurstWindow {
			t.Fatalf("with %.0f requests in hand the window hint is %d, want %d", tokens, got, codeBurstWindow)
		}
	}
}

// A list of the third format is a stripe's, and says it is of the text
// channel; the second and the first do not.
func TestRoomListsOfTheTextChannel(t *testing.T) {
	ids := []string{"a", "b"}
	list := transport.PackTextRooms(ids)
	got, striped, err := transport.UnpackRooms(list)
	if err != nil || !striped || len(got) != 2 || got[1] != "b" || !transport.TextRooms(list) {
		t.Fatalf("third format: %v, %v, %v, text %v", got, striped, err, transport.TextRooms(list))
	}
	if transport.TextRooms(transport.PackRooms(ids, true)) || transport.TextRooms(transport.PackRooms(ids, false)) || transport.TextRooms("not a list") {
		t.Fatal("a list of another format is taken for the third")
	}
}
