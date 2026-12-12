package cupsonline

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

// The text channel. A cups room is a shared editor: besides cursors its
// members change the room's text, rpc shared_editor_change_code with a
// patch, and the server hands the whole text to everyone in the room
// (publication code_update, and the same in the reply). One call carries
// tens of KB where one of cursors carries 512 bytes.
//
// The server works a room off at about fifteen calls a second (measured
// 09.12.2026: 50 and 100 a second were queued and worked off at 14) and
// counts every call on the bucket of the address as any other request
// (rpcBudget): two rooms at 15.8 calls a second were answered 429 after
// 34 s. So the rooms that write draw from one budget with a stock to spend
// at once and a rate to keep to (newCodeBudget); a lane is as fast as the
// budget lets it write, and a turn is asked for only once there is a call
// to make: a turn taken on every idle poll spent the whole stock in seven
// seconds without one request sent (09.12.2026).
//
// A room has one text, so one writer: the exit writes the even rooms and the
// client the odd ones. A lane of the stripe is a pair, this node's room to
// write and the peer's to read, so data and acks both have their way. The
// text is a marker line with a number that grows with every write, then the
// message in base64: whole pieces, [len u16][piece]..., as on the striped
// wire of cursors. Every write replaces the whole text, and the patch has to
// name what it replaces, so a call is twice the text: the client's message
// may be 65536 bytes and the text is cut for that.
//
// Measured limits this keeps to, in one place:
//
//   - a client message over 65536 bytes (one of 68 KB was tried) has its
//     socket closed at once;
//   - the patch is a string in diff-match-patch's text form, what the web
//     client's library makes (patch_make, patch_toText). An array of change
//     objects is refused: 400 "Not a valid string.";
//   - a text of 32 KB was relayed whole in 190 ms; versions grow by one per
//     call, in the order of the calls.

const (
	codeMagic = "OFX1"
	// codePieceBytes is the most one call carries, as a message of the
	// striped wire ([len u16][piece]...). With the patch naming the text it
	// replaces, the call is twice codePieceBytes in base64, and stays under
	// the server's 65536 with room to spare.
	codePieceBytes = 23000
	// codeAckRoom of a call is left to the stripe's ack that goes first: an
	// ack that lists no holes is a dozen bytes. A piece is cut to what is
	// left, so a call always carries the ack and a whole piece.
	codeAckRoom = 128
	// codeLineChars is how much base64 goes on one line of the text.
	codeLineChars = 1000
	// codeRPCMax is the largest client message the server takes.
	codeRPCMax = 65536
	// codeReplyTimeout is how long a call may wait for its reply: the server
	// answers in about 65 ms, and queues what it cannot work off at once.
	codeReplyTimeout = 5 * time.Second
)

// codeURI is what the editor's library writes into a patch for a piece of
// text: encodeURI, with the spaces put back afterwards (a percent sign of
// the text itself is encoded, so nothing else can look like an escaped one).
func codeURI(s string) string {
	const plain = "-_.!~*'();/?:@&=+$,#"
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte(plain, c) >= 0 {
			b.WriteByte(c)
			continue
		}
		const hex = "0123456789ABCDEF"
		b.WriteByte('%')
		b.WriteByte(hex[c>>4])
		b.WriteByte(hex[c&15])
	}
	return strings.ReplaceAll(b.String(), "%20", " ")
}

// patchHunk is one end of a patch's header: where the text of this side
// begins and how long it is, in diff-match-patch's spelling.
func patchHunk(start, n int) string {
	switch n {
	case 0:
		return strconv.Itoa(start) + ",0"
	case 1:
		return strconv.Itoa(start + 1)
	}
	return fmt.Sprintf("%d,%d", start+1, n)
}

// patchReplace is the patch that turns the whole of old into new, as
// patch_make(old, new) followed by patch_toText gives it: the header, a line
// for the text removed, a line for the text added.
func patchReplace(old, new string) string {
	var b strings.Builder
	b.WriteString("@@ -" + patchHunk(0, len(old)) + " +" + patchHunk(0, len(new)) + " @@\n")
	if old != "" {
		b.WriteByte('-')
		b.WriteString(codeURI(old))
		b.WriteByte('\n')
	}
	if new != "" {
		b.WriteByte('+')
		b.WriteString(codeURI(new))
		b.WriteByte('\n')
	}
	return b.String()
}

// encodeCode is the room text that carries blob: a marker line, so that any
// other text (somebody typing in the editor) is left alone, with a number
// that grows from write to write - the text is never the same twice, and a
// node recognises its own echoes by it - then blob in base64, in lines.
func encodeCode(seq uint32, blob []byte) string {
	text := base64.StdEncoding.EncodeToString(blob)
	var b strings.Builder
	b.Grow(len(codeMagic) + 12 + len(text) + len(text)/codeLineChars + 1)
	fmt.Fprintf(&b, "%s %d\n", codeMagic, seq)
	for len(text) > codeLineChars {
		b.WriteString(text[:codeLineChars])
		b.WriteByte('\n')
		text = text[codeLineChars:]
	}
	b.WriteString(text)
	return b.String()
}

// decodeCode is encodeCode backwards: false for a text that is not ours.
func decodeCode(code string) (blob []byte, seq uint32, ok bool) {
	if !strings.HasPrefix(code, codeMagic+" ") {
		return nil, 0, false
	}
	head, rest, found := strings.Cut(code[len(codeMagic)+1:], "\n")
	if !found {
		return nil, 0, false
	}
	n, err := strconv.ParseUint(head, 10, 32)
	if err != nil {
		return nil, 0, false
	}
	blob, err = base64.StdEncoding.DecodeString(strings.ReplaceAll(rest, "\n", ""))
	if err != nil {
		return nil, 0, false
	}
	return blob, uint32(n), true
}

// codeError is a reply the server gave as an error.
type codeError struct{ e interface{} }

func (c *codeError) Error() string {
	if m, ok := c.e.(map[string]interface{}); ok {
		return fmt.Sprintf("cups: %v: %v", m["code"], m["message"])
	}
	return fmt.Sprintf("cups: %v", c.e)
}

var (
	errCodeTimeout   = errors.New("cups: no reply to the call")
	errNoSocket      = errors.New("cups: room not connected")
	errTextLanePulls = errors.New("cups: a lane of the text channel is pulled from, not sent to")
)

type codeAnswer struct {
	obj map[string]interface{}
	err error
}

// call sends one rpc on the room's socket and waits for its reply.
func (w *cupsWS) call(method string, data map[string]interface{}, timeout time.Duration) (map[string]interface{}, error) {
	if !w.connected.Load() {
		return nil, errNoSocket
	}
	id := w.nextID()
	ch := make(chan codeAnswer, 1)
	w.codeMu.Lock()
	if w.codeWait == nil {
		w.codeWait = map[int64]chan codeAnswer{}
	}
	w.codeWait[id] = ch
	w.codeMu.Unlock()
	defer func() {
		w.codeMu.Lock()
		delete(w.codeWait, id)
		w.codeMu.Unlock()
	}()
	msg, err := codeCallJSON(id, method, data)
	if err != nil {
		return nil, err
	}
	if err := w.writeRaw(msg); err != nil {
		return nil, err
	}
	select {
	case a := <-ch:
		if a.err != nil {
			return nil, a.err
		}
		if e, ok := a.obj["error"]; ok {
			return nil, &codeError{e}
		}
		return a.obj, nil
	case <-time.After(timeout):
		return nil, errCodeTimeout
	case <-w.ctx.Done():
		return nil, errStopped
	}
}

// codeCallJSON is one rpc as it goes on the socket. Nothing in it is
// escaped beyond what JSON needs: the bytes count against the server's
// limit, and the text has no markup in it to protect.
func codeCallJSON(id int64, method string, data map[string]interface{}) ([]byte, error) {
	var msg bytes.Buffer
	enc := json.NewEncoder(&msg)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(map[string]interface{}{"id": id, "rpc": map[string]interface{}{"method": method, "data": data}}); err != nil {
		return nil, err
	}
	// Encode ends with a newline; the server takes the message without one.
	return bytes.TrimSuffix(msg.Bytes(), []byte("\n")), nil
}

// answerCode hands a reply to the call waiting for it; false when none is.
func (w *cupsWS) answerCode(id int64, obj map[string]interface{}, err error) bool {
	w.codeMu.Lock()
	ch := w.codeWait[id]
	delete(w.codeWait, id)
	w.codeMu.Unlock()
	if ch == nil {
		return false
	}
	ch <- codeAnswer{obj, err}
	return true
}

// failCodeCalls ends every call waiting on a socket that is gone.
func (w *cupsWS) failCodeCalls(err error) {
	w.codeMu.Lock()
	for id, ch := range w.codeWait {
		ch <- codeAnswer{err: err}
		delete(w.codeWait, id)
	}
	w.codeMu.Unlock()
}

// roomCode is the room's text just now, in one call: what a writer needs
// before its first write, and again when it no longer knows what it replaced.
func (w *cupsWS) roomCode() (string, error) {
	a := w.auth()
	rep, err := w.call("shared_editor_room_info", map[string]interface{}{"room": a.roomUUID}, codeReplyTimeout)
	if err != nil {
		return "", err
	}
	data, _ := rep["rpc"].(map[string]interface{})["data"].(map[string]interface{})
	code, _ := data["code"].(string)
	return code, nil
}

// writeCode replaces the room's text with new and waits for the server to
// have done it.
func (w *cupsWS) writeCode(new string) error {
	a := w.auth()
	_, err := w.call("shared_editor_change_code", map[string]interface{}{
		"diff": patchReplace(w.codeLast, new), "room": a.roomUUID, "user": a.userUUID,
	}, codeReplyTimeout)
	if err == nil {
		w.codeLast = new
	}
	return err
}

// readCode hands on the message in a code publication of the room: the peer's,
// not this node's own echo (its number is never above the last one it wrote).
func (w *cupsWS) readCode(data map[string]interface{}) {
	payload, _ := data["payload"].(map[string]interface{})
	code, _ := payload["code"].(string)
	blob, seq, ok := decodeCode(code)
	if !ok || seq <= w.codeSeq.Load() {
		return
	}
	w.readPieces(blob)
}

// codeLoop is sendLoop for a room of the text channel that this node
// writes. Each turn takes from the stripe what one call may carry - the ack
// first, as many pieces as fit - and with something to send waits for the
// node's turn on the budget, writes it and waits for the reply: the server
// works one call off in about 70 ms, so the replies and the budget are the
// clock, and nothing queues up between here and the room.
//
// Pieces the stripe handed over are its business again when they are not
// written: it resends what the far end never acks. This loop only never
// loses one it could still write: what does not fit a call waits for the next.
func (w *cupsWS) codeLoop(src func(max int) [][]byte) {
	var (
		next  codeHeld // what did not fit the last call
		again bool     // a call just went out: ask the stripe again before waiting
	)
	for w.ctx.Err() == nil {
		if !w.connected.Load() {
			// A new socket finds the text as it was left: the first write of
			// the next connection asks for it.
			w.codeLast, w.codeKnown, next, again = "", false, codeHeld{}, false
			if !sleepCtx(w.ctx, 50*time.Millisecond) {
				return
			}
			continue
		}
		if next.data == nil && !again {
			// Wait for the stripe to have something; it wakes this room.
			idle := time.NewTimer(lanePollIdle)
			select {
			case <-w.ctx.Done():
				idle.Stop()
				return
			case <-w.wake:
			case <-idle.C:
			}
			idle.Stop()
			if !w.connected.Load() {
				continue
			}
		}
		again = false
		var blob []byte
		blob, next = takeCodeBlob(src, next, codePieceBytes) // next is the loop's own: what this call holds back
		if len(blob) == 0 {
			continue // nothing to send: no request is spent on an idle turn
		}
		// The node's turn for a request comes once there is a call to make.
		if b := w.budget; b != nil && !b.wait(w.ctx) {
			return
		}
		if len(blob) < codeLingerBytes && next.data == nil {
			blob, next = w.lingerCode(src, blob)
		}
		if !w.codeKnown {
			code, err := w.roomCode()
			if err != nil {
				if next.flags != 0 {
					next = codeHeld{} // its first part was in the call not made
				}
				if !w.codeCallFailed("room info", err, 250*time.Millisecond) {
					return
				}
				continue
			}
			w.codeLast, w.codeKnown = code, true
		}
		w.codeSeq.Add(1)
		err := w.writeCode(encodeCode(w.codeSeq.Load(), blob))
		switch {
		case err == nil:
			w.stats.packetsSent.Add(uint64(countPieces(blob)))
			w.stats.bytesSent.Add(uint64(len(blob)))
			w.stats.batchesSent.Add(1)
			// The call took its time: the stripe may have more without having
			// rung again since. Asked once more at once, then the room waits.
			again = true
		case errors.Is(err, errStopped):
			return
		default:
			// Not written: the stripe resends what the far end never acks.
			w.stats.dropped.Add(1)
			if !codeRefusal(err) {
				// Not refused, so not written into the text the patch named:
				// the next write asks for the text first. A refusal leaves
				// the text as it was.
				w.codeKnown = false
			}
			if next.flags != 0 {
				next = codeHeld{} // its first part was in the call not made
			}
			if !w.codeCallFailed("write", err, 100*time.Millisecond) {
				return
			}
		}
	}
}

// codeLingerBytes is a message small enough to be given a moment to grow,
// and the moments: with a stock of calls in hand a call is cheap and a few
// dozen milliseconds make one message of what comes together; without one
// the acks of a download in the other direction would take the rate's every
// call, a few hundred bytes at a time.
const codeLingerBytes = 2048

var (
	codeLingerStocked = 40 * time.Millisecond
	codeLingerSpent   = 200 * time.Millisecond
)

// lingerCode gives a small message its moment: pieces that the stripe hands
// over meanwhile go into the same call. blob is a message as takeCodeBlob
// makes it, and so is what comes back, with what did not fit for the call
// after.
func (w *cupsWS) lingerCode(src func(max int) [][]byte, blob []byte) ([]byte, codeHeld) {
	wait := codeLingerSpent
	if b := w.budget; b == nil || b.stocked() {
		wait = codeLingerStocked
	}
	deadline := time.Now().Add(wait)
	held := codeHeld{}
	for len(blob) < codeLingerBytes && held.data == nil {
		d := time.Until(deadline)
		if d <= 0 {
			break
		}
		idle := time.NewTimer(d)
		select {
		case <-w.ctx.Done():
			idle.Stop()
			return blob, held
		case <-w.wake:
		case <-idle.C:
		}
		idle.Stop()
		var more []byte
		more, held = takeCodeBlob(src, codeHeld{}, codePieceBytes-len(blob))
		blob = append(blob, more...)
	}
	return blob, held
}

// codeRefusal says whether a call's error is the server's 429: the bucket
// of this address is spent.
func codeRefusal(err error) bool {
	var c *codeError
	if !errors.As(err, &c) {
		return false
	}
	m, _ := c.e.(map[string]interface{})
	code, _ := m["code"].(float64)
	return code == 429
}

// codeCallFailed reports a call of the text channel that did not go through
// and waits what is due, false when the room is stopped meanwhile. A
// refusal is not this room's fault but the address's: the budget pauses
// every room, and asking again would only make the server refuse longer
// (it kept refusing for 15-20 s to a node that asked again every 250 ms).
// Anything else is a moment's fault, waited for as long as retry says.
func (w *cupsWS) codeCallFailed(what string, err error, retry time.Duration) bool {
	wait := retry
	if codeRefusal(err) {
		if b := w.budget; b != nil {
			wait = b.refused(time.Now())
		} else {
			wait = time.Second
		}
		utils.Debugf("[CUPS] text %s: %s refused (429), the address is out of requests; every room waits %.1f s: %v",
			shortRoom(w.roomUUID), what, wait.Seconds(), err)
	} else {
		utils.Debugf("[CUPS] text %s: %s: %v", shortRoom(w.roomUUID), what, err)
	}
	return sleepCtx(w.ctx, wait)
}

// A message of the text channel is [len u16][flags u8][piece]...: the
// striped wire's [len][piece] with a flags byte. The stripe hands pieces over
// whole and cuts nothing smaller than its own piece size (22 KB; a frame of
// the tunnel is a piece, 1.5-10 KB), and a call takes 23 KB: two frames of
// 8.6 KB went in and the third did not, so a quarter of every call went
// empty (09.12.2026: 18 KB in a call that takes 22.9). So the next piece is
// cut at the room left in the message. A cut piece has a number: its first
// part is an entry with pieceHead and [number u16] after the flags, its rest
// one with pieceTail and the same number, in this message or the next.
//
// A part whose other part never comes is dropped: the stripe did not see the
// piece whole, times out and sends it again - whole, or cut elsewhere - and
// the parts of the earlier try have a number of their own. The number is
// what tells the rest of a piece from the rest of the piece before it, whose
// first part went in a message the server did not relay. A call carries the
// length of its data only; a cut part's number comes after the flags, and is
// not counted in it.
const (
	pieceHead  = 1
	pieceTail  = 2
	entryBytes = 3 // [len u16][flags u8]
	cutIDBytes = 2 // the number, after the flags of a cut part
)

// codeCutMin is the least data a cut piece's first part gets: a smaller part
// is not worth an entry, the piece waits whole for the next call.
const codeCutMin = 2048

// codeHeld is what a call could not take and the next one starts with: a
// piece whole, or the rest of one that was cut (flags and number set).
type codeHeld struct {
	data  []byte
	flags byte
	id    uint16
}

// codeCuts numbers the cut pieces, every writer alike, and never from the
// start: the number is what tells the rest of one cut from the rest of
// another, and a reader may be waiting for a rest from before the writer
// came back. The stripe has no check on a piece, so no two parts may be
// taken for one piece.
var codeCuts atomic.Uint32

// nextCut is the number of the cut piece just made.
func nextCut() uint16 { return uint16(codeCuts.Add(1)) }

// takeCodeBlob takes from the stripe what one call carries: first what the
// call before held, then as many pieces as fit, the last of them cut to the
// room left when there is codeCutMin of it (numbered by nextCut). What does
// not fit is held for the call after.
func takeCodeBlob(src func(max int) [][]byte, held codeHeld, limit int) (blob []byte, next codeHeld) {
	blob = make([]byte, 0, limit)
	put := func(p []byte, flags byte, id uint16) {
		blob = append(blob, byte(len(p)>>8), byte(len(p)), flags)
		if flags != 0 {
			blob = append(blob, byte(id>>8), byte(id))
		}
		blob = append(blob, p...)
	}
	if held.data != nil {
		n := entryBytes + len(held.data)
		if held.flags != 0 {
			n += cutIDBytes
		}
		if n > limit {
			return nil, held // bigger than a call: the stripe never cuts one so big
		}
		put(held.data, held.flags, held.id)
	}
	for len(blob)+entryBytes < limit {
		pieces := src(1)
		if len(pieces) == 0 {
			break
		}
		for _, p := range pieces {
			if len(blob)+entryBytes+len(p) <= limit {
				put(p, 0, 0)
				continue
			}
			if room := limit - len(blob) - entryBytes - cutIDBytes; room >= codeCutMin {
				id := nextCut()
				put(p[:room], pieceHead, id)
				next = codeHeld{data: p[room:], flags: pieceTail, id: id}
				break
			}
			next = codeHeld{data: p}
			break
		}
		if next.data != nil {
			break
		}
	}
	return blob, next
}

// countPieces is how many pieces a message carries, whole or in part.
func countPieces(blob []byte) int {
	n := 0
	for len(blob) >= entryBytes {
		ln, extra := entrySize(blob)
		if ln == 0 || entryBytes+extra+ln > len(blob) {
			break
		}
		n++
		blob = blob[entryBytes+extra+ln:]
	}
	return n
}

// entrySize is the data length of the entry at the start of a message and
// how many more bytes of header it has than entryBytes (a cut part's
// number); a length of 0 with nothing after it for a message too short.
func entrySize(e []byte) (ln, extra int) {
	if len(e) < entryBytes {
		return 0, 0
	}
	if e[2] != 0 {
		extra = cutIDBytes
	}
	return int(binary.BigEndian.Uint16(e)), extra
}

// readPieces hands the stripe the pieces in a message of the text channel,
// joining the cut ones (see takeCodeBlob). The first part of a cut waits for
// the rest of its number; a rest that finds none waiting is dropped. A whole
// piece, or the first part of another cut, ends the waiting: the stripe did
// not see that piece whole and sends it again, and its parts of that earlier
// try are not glued to what comes now.
func (w *cupsWS) readPieces(chunk []byte) {
	count, total := 0, 0
	for len(chunk) >= entryBytes {
		ln, extra := entrySize(chunk)
		if ln == 0 || entryBytes+extra+ln > len(chunk) {
			break
		}
		var id uint16
		if extra != 0 {
			id = binary.BigEndian.Uint16(chunk[entryBytes:])
		}
		flags, data := chunk[2], chunk[entryBytes+extra:entryBytes+extra+ln]
		chunk = chunk[entryBytes+extra+ln:]
		switch flags {
		case pieceHead:
			w.codeHead = append(w.codeHead[:0], data...) // a copy: the room reuses its buffer
			w.codePartID = id
			continue
		case pieceTail:
			if w.codeHead == nil || w.codePartID != id {
				continue // its first part never came
			}
			data = append(w.codeHead, data...)
		}
		w.codeHead = nil
		if w.onData != nil {
			w.onData(data)
		}
		count++
		total += len(data)
	}
	if count > 0 {
		w.stats.packetsRecv.Add(uint64(count))
		w.stats.bytesRecv.Add(uint64(total))
		w.stats.batchesRecv.Add(1)
	}
}

// codeLane is one lane of the stripe over the text channel: what this node
// sends goes into the room it writes (tx), what the peer sends comes out of
// the room the peer writes (rx).
type codeLane struct {
	tx, rx *cupsWS
	cb     func([]byte) // set by the stripe before the rooms start
}

func (l *codeLane) Start() error { return nil }
func (l *codeLane) Stop() error  { return nil }

// Send is not how a lane of the text channel carries data: the stripe pulls.
func (l *codeLane) Send([]byte) error { return errTextLanePulls }

func (l *codeLane) Receive(cb func([]byte)) {
	l.cb = cb
	l.rx.onData = l.deliver
}

// deliver hands the stripe a copy: the room reuses its receive buffer as soon
// as onData returns, and the stripe keeps pieces until their turn comes.
func (l *codeLane) deliver(b []byte) {
	if l.cb != nil {
		l.cb(append([]byte(nil), b...))
	}
}

// IsConnected says whether the lane can send now; a room the peer writes and
// this node has lost shows as pieces that are never acked, which the stripe
// already handles.
func (l *codeLane) IsConnected() bool { return l.tx.connected.Load() }

func (l *codeLane) Stats() transport.TransportStats {
	a, b := l.tx.stats, l.rx.stats
	return transport.TransportStats{
		BytesSent:     a.bytesSent.Load(),
		BytesReceived: b.bytesRecv.Load(),
		PacketsSent:   a.packetsSent.Load(),
		PacketsRecv:   b.packetsRecv.Load(),
		Reconnects:    a.reconnects.Load() + b.reconnects.Load(),
		Connected:     l.IsConnected(),
	}
}

// SetFrameSource implements transport.FramePuller.
func (l *codeLane) SetFrameSource(src func(max int) [][]byte) { l.tx.pull.Store(&src) }

// Wake implements transport.LaneWaker.
func (l *codeLane) Wake() {
	select {
	case l.tx.wake <- struct{}{}:
	default:
	}
}

// codeLanes is the stripe's lanes over the text channel: lane k joins this
// node's k-th room to write with the peer's k-th. A room to write of this
// node with no room of the peer's left to pair it with carries nothing.
func (t *CupsonlineTransport) codeLanes() []transport.Transport {
	var mine, theirs []*cupsWS
	for _, ws := range t.wss {
		if ws.writer {
			mine = append(mine, ws)
		} else {
			theirs = append(theirs, ws)
		}
	}
	lanes := make([]transport.Transport, min(len(mine), len(theirs)))
	for i := range lanes {
		lanes[i] = &codeLane{tx: mine[i], rx: theirs[i]}
	}
	return lanes
}
