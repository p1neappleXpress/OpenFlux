package cupsonline

import (
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

// A striped cups transport runs a transport.StripedTransport over its rooms,
// one lane per room: every room is a WebSocket of its own with its own send
// clock (SendInterval), so N rooms carry N times what one does. The stripe
// numbers the pieces, restores their order on the far side and resends what
// a dropped socket lost, so the tunnel sees one ordered link instead of
// frames that overtake each other between rooms.

// A piece is what one change_cursors call carries alone, next to the
// stripe's ack: a call takes maxCursorsPerCall cursors of four payload bytes
// (stripeMessageBytes), and of those the chunk length takes two, the ack
// its header, and the piece its own length prefix and the stripe header.
const stripePieceBytes = stripeMessageBytes - 2 - stripeAckBytes - 2 - 2 - 10

// stripeAckBytes is the size of an ack that lists no holes.
const stripeAckBytes = 10

// stripeOptions: a cups room loses nothing while its socket is up, so no
// spare-room copies; it answers a busy message in up to a second or so, so a
// lane counts as dead only after seconds of silence.
var stripeOptions = transport.StripeOptions{
	PieceBytes: stripePieceBytes,
	DeadAfter:  3 * time.Second,
	NoDups:     true,
	NoFEC:      true,
	// A piece is acked with the receiver's next ack, which waits for its
	// interval and then for its turn on the receiver's budget, and the relay
	// holds a message now and then for a second or two: an eighth to a fifth
	// of all pieces took longer than 1.5 s to come back, and each was sent a
	// second time out of the budget (09.12.2026). A piece that a later piece
	// of the same lane overtook is resent long before this; only the tail of
	// a burst waits for the timeout.
	InitRTO:  3 * time.Second,
	MinRTO:   3 * time.Second,
	MaxRTO:   8 * time.Second,
	NoPacing: true,
	// CoDel must sit above the room relay RTT (0.4-1 s) or it drops
	// pieces the relay is still delivering.
	CodelTarget:   1500 * time.Millisecond,
	CodelInterval: 6 * time.Second,
	HoleDeadline:  10 * time.Second,
	LaneWindow:    true,
}

// inflightTime is how long of its own rate a cups node declares as in flight
// for the tunnel's TCP (transport.WindowHinter). The tunnel's round trip is
// far more than the relay's 0.5 s: a send waits for its turn on the budget
// and the ack for its turn on the far end's, 1.4-2.2 s in all. Measured
// 09.12.2026 at the default budget (7.3 KB/s) through an exit for a client
// on another network: a window of 10.9 KB (the rate times 1.5 s) carried
// 2.6 KB/s, 32 KB 5.7 KB/s, 64 KB 4.4 KB/s - a longer queue than that, and
// CoDel began to cut it.
const inflightTime = 4500 * time.Millisecond

// InflightBytes implements transport.WindowHinter: what the rooms can have in
// flight, the budget's pieces a second times inflightTime. The tunnel's TCP
// keeps no more than that in flight. With the buffers of a fast path it put
// hundreds of KB there, seconds of queue in front of the rooms, and every
// frame CoDel cut out of it was a hole in the TCP stream; with a window of
// its own rate the tunnel runs at four fifths of the budget.
func (t *CupsonlineTransport) InflightBytes() int {
	if t.code {
		// The rooms' own speed over the tunnel's round trip, whether or not
		// the node has a stock of calls just now: once the stock is spent the
		// stripe's queue holds the difference for a moment, and its CoDel
		// keeps that short. The window is not made smaller when the stock is
		// spent - the tunnel's TCP only ever raises it (TCPTunnel.watchMTU).
		b := t.budget
		if b == nil || b.rateNow() <= 0 {
			return 0
		}
		return codeBurstWindow
	}
	rate := t.config.RPCRate
	if rate == 0 {
		rate = rpcBudgetRate
	}
	if rate < 0 {
		return 0 // unlimited, as in tests: not a slow carrier
	}
	return int(rate * float64(stripePieceBytes) * inflightTime.Seconds())
}

// startStripe makes every room a lane and starts the stripe. The rooms' own
// goroutines are started by Start right after, already pulling. Over the text
// channel a lane is a pair of rooms (codeLane).
func (t *CupsonlineTransport) startStripe() error {
	var lanes []transport.Transport
	if t.code {
		lanes = t.codeLanes()
	} else {
		lanes = make([]transport.Transport, len(t.wss))
		for i, ws := range t.wss {
			l := &cupsLane{ws: ws}
			ws.onData = l.deliver
			lanes[i] = l
		}
	}
	st := transport.NewStripedTransport(lanes)
	opts := stripeOptions
	if t.code {
		// The text channel: a piece is a whole call of tens of KB, the server
		// answers in about 65 ms and loses nothing, and the writer waits for
		// every reply, so the stripe has no queue of its own to police.
		opts = codeStripeOptions
	}
	opts.AckInterval = ackInterval
	if t.config.AckInterval > 0 {
		opts.AckInterval = t.config.AckInterval
	}
	opts.PieceBytes = min(opts.PieceBytes, stripeMessageBytes-2-2-10)
	if t.code {
		opts.PieceBytes = codePieceBytes - 2 - codeAckRoom
	}
	st.SetOptions(opts)
	st.Receive(t.CallReceive)
	if err := st.Start(); err != nil {
		return err
	}
	t.stripe.Store(st)
	return nil
}

// codeStripeOptions is stripeOptions for the text channel (code.go).
var codeStripeOptions = transport.StripeOptions{
	PieceBytes: codePieceBytes - 2 - codeAckRoom,
	DeadAfter:  3 * time.Second,
	NoDups:     true,
	NoFEC:      true,
	InitRTO:    time.Second,
	MinRTO:     500 * time.Millisecond,
	MaxRTO:     6 * time.Second,
	NoPacing:   true,
	// The stripe's own timeout (the round trip, four times its variance and
	// two ack intervals) is about a second here once the lane has a round
	// trip: a call leaves as the one before it is answered, after its turn
	// on the budget. A piece sent again before its ack costs a request, and
	// CoDel must sit above the queue a connection that began on a stock has
	// left once the stock is spent (see InflightBytes).
	CodelTarget:   time.Second,
	CodelInterval: 3 * time.Second,
	HoleDeadline:  5 * time.Second,
	// No lane window: the writer is the window. A room has one call in
	// flight at a time and takes what one call carries, so a slow room takes
	// as rarely as it answers. The stripe's window counts pieces, and here a
	// piece is a frame of one to a few packets (1.5-9 KB): twenty-four of
	// them are a call and a half, and with the ack a quarter of a second on
	// its way that held a lane to 120 KB/s however much the room would take
	// (09.12.2026).
	LaneWindow: false,
}

// codeBurstWindow is what the tunnel keeps in flight over the text channel:
// the rooms' own speed (15 calls a second a room; two lanes carried 4 Mbit/s)
// over the tunnel's round trip of about 0.6 s - two relay hops and the ack's
// turn. Once a node's stock of calls is spent and it keeps to its rate, the
// stripe's queue holds the difference for a moment; its CoDel keeps that
// short, and the window stays: the tunnel's TCP never lowers one.
const codeBurstWindow = 256 * 1024

// stripeMessageBytes is the most payload one change_cursors call may pack:
// maxCursorsPerCall cursors of two two-byte coordinates.
const stripeMessageBytes = maxCursorsPerCall * 2 * stripedBytesPerNumber

// cupsLane is one room as a stripe lane. The room's connection is run by the
// transport; the lane only hands the stripe its traffic and its clock.
type cupsLane struct {
	ws *cupsWS
	cb func([]byte) // set by the stripe before the room starts
}

func (l *cupsLane) Start() error { return nil }
func (l *cupsLane) Stop() error  { return nil }

// Send carries the stripe's out-of-band frames; its data comes by pull.
func (l *cupsLane) Send(b []byte) error { return l.ws.Send(b) }

func (l *cupsLane) Receive(cb func([]byte)) { l.cb = cb }

// deliver hands the stripe a copy: the room reuses its receive buffer as soon
// as onData returns, and the stripe keeps pieces until their turn comes.
func (l *cupsLane) deliver(b []byte) {
	if l.cb != nil {
		l.cb(append([]byte(nil), b...))
	}
}

func (l *cupsLane) IsConnected() bool { return l.ws.connected.Load() }

func (l *cupsLane) Stats() transport.TransportStats {
	st := l.ws.stats
	return transport.TransportStats{
		BytesSent:     st.bytesSent.Load(),
		BytesReceived: st.bytesRecv.Load(),
		PacketsSent:   st.packetsSent.Load(),
		PacketsRecv:   st.packetsRecv.Load(),
		Reconnects:    st.reconnects.Load(),
		Connected:     l.ws.connected.Load(),
	}
}

// SetFrameSource implements transport.FramePuller.
func (l *cupsLane) SetFrameSource(src func(max int) [][]byte) { l.ws.pull.Store(&src) }

// Wake implements transport.LaneWaker.
func (l *cupsLane) Wake() {
	select {
	case l.ws.wake <- struct{}{}:
	default:
	}
}
