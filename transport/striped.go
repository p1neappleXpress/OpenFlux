package transport

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	mrand "math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/p1neappleXpress/OpenFlux/utils"
)

// StripedTransport spreads frames over several child transports (lanes), puts
// them back in order on the receiving side and resends what the carrier
// loses, so the tunnel above it sees one ordered, lossless link.
//
// The Telemost SFU drops 10-30% of what it relays, in bursts. TCP inside the
// tunnel cannot live with that: each loss it sees cuts its window, and a lost
// retransmission costs it a timeout. So the stripe is a reliable link layer:
//
//   - Frames are cut into pieces that fit one lane packet, each with its own
//     seq. Lanes pull pieces on their own send clock (FramePuller): the ack
//     first, then retransmissions, then new data. A piece is stamped with the
//     lane and that lane's transmission count at the moment it really leaves.
//   - The receiver delivers strictly in seq order and, every ackInterval while
//     data flows, acks: the lowest seq it still misses, the highest it has
//     and the missing runs in between. Acks are cumulative, so a lost ack
//     costs only the wait for the next one.
//   - The sender declares a piece lost as soon as a piece that left after it
//     on the same lane is acked (a lane is FIFO), or once it is older than the
//     link's retransmission timeout, and resends it ahead of new data, on
//     another lane if there is one. Tick room the data leaves unused carries
//     early second copies of overdue pieces; a lane whose packets stop
//     arriving altogether only gets a probe now and then.
//   - New data waits in one queue shared by all lanes, managed by CoDel: when
//     the lanes cannot keep up, a frame is dropped at the head now and then -
//     the congestion signal TCP expects - instead of a deep queue that only
//     adds latency.
type StripedTransport struct {
	lanesMu  sync.RWMutex
	lanes    []Transport
	readyAt  []time.Time
	src      LaneSource
	maxLanes int
	scale    bool
	accepted atomic.Uint64
	dropped  atomic.Uint64

	cbMu sync.RWMutex
	cb   func([]byte)

	ro *reorderBuffer

	laneSent, laneRecv [maxStripeLanes]atomic.Uint64

	watchMu sync.Mutex
	watched map[string]bool
	watchAt time.Time

	snd sender
	asm []byte // frame being reassembled (delivery goroutine only)

	ackSent, ackRecv atomic.Uint64

	pumpMu sync.Mutex
	pumps  []chan struct{} // wake-ups of the lanes that cannot pull
	wakers []LaneWaker     // pulling lanes that sleep while there is nothing

	stopOnce  sync.Once
	done      chan struct{}
	ackEvery  time.Duration // 0: ackInterval
	batchHint int           // see PreferredBatchBytes

	healthDeadline time.Duration
	allDeadSince   time.Time

	// fecOn: this side makes lost pieces out of parity (striped_fec.go) and
	// keeps what it needs for that; fec is its decoder.
	fecOn bool
	fec   *fecDecoder
}

const maxStripeLanes = 64

// ErrAllLanesDead is returned by Close when every lane has been dead longer
// than HealthDeadline.  The caller should restart the process.
var ErrAllLanesDead = fmt.Errorf("stripe: all lanes dead")

// MaxLanes is the most lanes a stripe runs, so a carrier can cap how many
// rooms/channels it opens.
func MaxLanes() int { return maxStripeLanes }

// FramePuller is a lane whose send clock takes frames from a source on every
// tick (up to max of them) instead of draining a queue filled by Send.
type FramePuller interface {
	SetFrameSource(src func(max int) [][]byte)
}

// LaneWaker is a FramePuller that sleeps while the stripe has nothing for it
// (a WebSocket lane has no clock of its own to tick on); Wake tells it there
// is something now. It must not block.
type LaneWaker interface {
	Wake()
}

// LossReporter is implemented by lanes that know their recent uplink loss
// fraction (0..1), for the stats.
type LossReporter interface {
	UplinkLoss() float64
}

// Wire formats. The first byte tells them apart from each other and from the
// lanes' own filler, which carries no stripe header at all.
//
//	data  [0xA7][seq u32][low u32][flag u8][piece]
//	ctl   [0xA8][JSON {"watch":[lane ids]}]
//	ack   [0xAE][cum u32][hi u32][n u8][(start u32, count u16) * n]
//
// low is the lowest seq the sender still waits to hear about: a receiver that
// starts listening mid-stream begins there, not at whatever arrives first. An
// ack says: every seq below cum has arrived (or was given up on), and of
// cum..hi everything has arrived except the n missing runs.
const (
	stripeMagic    = 0xA7
	stripeCtlMagic = 0xA8
	stripeAckMagic = 0xAE
	stripeHeader   = 9
	ackHeader      = 10
	ackMaxRuns     = 100
)

// Piece flags: the first byte of every data payload.
const (
	pieceCont = 1 // continues the previous piece
	pieceMore = 2 // another piece follows
	// pieceFast marks a piece that is a whole frame sent ahead of the queue
	// (SendUrgent): the receiver hands it up at once, not when the holes
	// before it close. A receiver of a build without it ignores the bit.
	pieceFast = 16
)

func envIntOr(name string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil && n > 0 {
		return n
	}
	return def
}

func envMs(name string, def int) time.Duration {
	return time.Duration(envIntOr(name, def)) * time.Millisecond
}

var (
	// stripePieceBytes is the most a piece carries: one lane fragment
	// (TELEMOST_FRAG_BYTES minus its 8-byte header) minus the stripe header
	// and flag, so every piece is exactly one lane packet.
	stripePieceBytes = envIntOr("STRIPE_PIECE_BYTES", envIntOr("TELEMOST_FRAG_BYTES", 1312)-8-stripeHeader-1)

	// ackInterval is how often the receiver acks while data flows.
	ackInterval = envMs("STRIPE_ACK_MS", 10)

	// holeDeadline is how long a hole may hold later frames back before it is
	// given up on. Retransmission normally fills it in one or two round trips,
	// but the SFU now and then stops forwarding every lane for a few seconds
	// (it renegotiates the subscriptions when someone joins or leaves); the
	// tunnel's TCP waits that out (see tcpMinRTO) and loses nothing.
	holeDeadline = envMs("STRIPE_HOLE_MS", 5000)

	// CoDel on the shared send queue: when the oldest frame has waited longer
	// than codelTarget for a whole codelInterval, drop at the head, faster
	// while it lasts. The carrier's rate swings by half from second to second
	// and the tunnel's round trip is 100-500 ms: with a 30 ms target every
	// swing cost TCP a drop and seconds of regrowth (between two phones, 3
	// lanes: 1.2-1.7 MB/s on average against 3.0-3.2 with these values, the
	// same lanes and pacing).
	codelTarget   = envMs("STRIPE_CODEL_TARGET_MS", 150)
	codelInterval = envMs("STRIPE_CODEL_INTERVAL_MS", 600)

	// sendQueueLimit bounds the send queue (bytes) whatever CoDel decides.
	sendQueueLimit = envIntOr("STRIPE_QUEUE_BYTES", 4<<20)
)

// laneReorderSlack: a piece counts as lost once a piece that left more than
// this many transmissions after it on the same lane has been acked. A lane is
// FIFO end to end (one RTP stream), so any later piece will do.
const laneReorderSlack = 0

// LaneSource creates additional lanes on demand and may ask for one itself
// (e.g. a receiver that sees a new peer lane nobody is watching yet).
type LaneSource interface {
	NewLane() Transport
	SetGrowHook(func())
}

// WatchSource reports the far-side lane IDs this node is subscribed to.
type WatchSource interface {
	Watching() []string
}

// LaneIDer is a lane with an identity the far side can name in a watch list.
type LaneIDer interface {
	LaneID() string
}

// StripeOptions tune a stripe for its carrier. The defaults fit Telemost:
// small pieces (one SFU packet), lanes that lose packets, a round trip of a
// few hundred milliseconds. Lanes over a WebSocket (cups.online, Avito) carry
// whole messages of kilobytes, lose nothing while the socket is up and may
// take a second to answer a big message.
type StripeOptions struct {
	// PieceBytes is the most one piece carries (0: the default).
	PieceBytes int
	// DeadAfter is how long a lane that keeps sending may hear nothing back
	// before it counts as dead and only probes (0: the default, 600 ms).
	DeadAfter time.Duration
	// NoDups turns off the spare-room copies of overdue pieces: a lane that
	// does not lose packets only wastes its turn on them.
	NoDups bool
	// NoFEC turns off parity (striped_fec.go): a lane that loses nothing has
	// no use for it. On by default - the lanes over an SFU lose.
	NoFEC bool
	// InitRTO, MinRTO, MaxRTO bound the retransmission timeout for a carrier
	// whose lanes answer in seconds (a throttled chat): the defaults (500 ms
	// until measured, at most 2 s) resend every piece before its ack can
	// arrive, which never lets a round trip be measured and floods the lane.
	// 0: the default.
	InitRTO, MinRTO, MaxRTO time.Duration
	// HoleDeadline is how long the receiver waits on a missing piece before
	// skipping it (0: the default, STRIPE_HOLE_MS).
	HoleDeadline time.Duration
	// AckInterval is how often the receiver acks while data flows (0: the
	// default, STRIPE_ACK_MS). A carrier limited by messages per second wants
	// few, big ones: every ack is a message.
	AckInterval time.Duration
	// LaneWindow gives each lane a delay-based window of pieces in flight, for
	// lanes that lose nothing but queue (rooms, documents, chats); needed to
	// stripe lanes of very different speed. STRIPE_LANEWIN=0/1 overrides.
	LaneWindow bool
	// NoPacing turns off the lanes' loss-driven rate pacing: it is made for an
	// SFU that drops what a lane sends too fast. A lane that loses nothing
	// (room, document, chat) and only answers late looks "lossy" to it
	// whenever a timeout fires, and gets throttled for nothing.
	NoPacing bool
	// HealthDeadline: if every lane is dead for this long, Close the stripe
	// with ErrAllLanesDead so the caller (run.sh) can restart. 0 = no check.
	HealthDeadline time.Duration
	// CodelTarget and CodelInterval set the sender queue's CoDel (0: the
	// defaults, 150 ms / 600 ms, for round trips of tens of ms). A carrier
	// that takes a second to answer keeps a queue of about a round trip and
	// must not have it dropped as "standing".
	CodelTarget, CodelInterval time.Duration
}

// SetOptions applies o; call it before Start.
func (s *StripedTransport) SetOptions(o StripeOptions) {
	s.snd.mu.Lock()
	defer s.snd.mu.Unlock()
	s.snd.pieceBytes, s.snd.noDups = o.PieceBytes, o.NoDups
	s.snd.fecOn = !o.NoFEC && fecEnv && fecFits(o.PieceBytes)
	s.snd.rtoInit, s.snd.rtoMin, s.snd.rtoMax = o.InitRTO, o.MinRTO, o.MaxRTO
	s.snd.codelTarget, s.snd.codelInterval = o.CodelTarget, o.CodelInterval
	for i := range s.snd.lane {
		s.snd.lane[i].noPace = o.NoPacing
	}
	on := o.LaneWindow
	switch os.Getenv("STRIPE_LANEWIN") {
	case "0":
		on = false
	case "1":
		on = true
	}
	for i := range s.snd.lane {
		s.snd.lane[i].winOn = on
	}
	s.fecOn = s.snd.fecOn
	if s.ro != nil {
		s.ro.fec = s.fecOn
	}
	if o.AckInterval > 0 && os.Getenv("STRIPE_ACK_MS") == "" {
		s.ackEvery = o.AckInterval
	}
	if o.HoleDeadline > 0 {
		s.snd.giveUp = o.HoleDeadline + 3*time.Second
		s.ro.mu.Lock()
		s.ro.hole = o.HoleDeadline
		s.ro.mu.Unlock()
	}
	for i := range s.snd.lane {
		s.snd.lane[i].deadAfter = o.DeadAfter
	}
	s.healthDeadline = o.HealthDeadline
}

// SetHealthDeadline sets the deadline after which the stripe closes itself if
// all lanes stay dead. Zero disables the check.
func (s *StripedTransport) SetHealthDeadline(d time.Duration) {
	s.healthDeadline = d
}

// NewStripedTransport joins lanes into one transport. Both ends must stripe.
func NewStripedTransport(lanes []Transport) *StripedTransport {
	return NewStripedTransportAuto(lanes, nil, len(lanes), false)
}

// NewStripedTransportAuto is NewStripedTransport plus growth: src supplies new
// lanes up to maxLanes; with autoscale the sender adds a lane whenever the
// lanes stay backed up and stops once a new lane no longer adds throughput.
// Lanes are never removed.
func NewStripedTransportAuto(lanes []Transport, src LaneSource, maxLanes int, autoscale bool) *StripedTransport {
	if maxLanes > maxStripeLanes {
		maxLanes = maxStripeLanes
	}
	s := &StripedTransport{lanes: lanes, readyAt: make([]time.Time, len(lanes)), src: src,
		maxLanes: maxLanes, scale: autoscale, done: make(chan struct{})}
	s.snd.init()
	s.snd.fecOn = fecEnv && fecFits(0)
	s.fecOn = s.snd.fecOn
	s.fec = newFECDecoder()
	s.ro = newReorderBuffer(s.deliverPiece, s.done)
	s.ro.fec = fecEnv
	if src != nil {
		src.SetGrowHook(func() { go s.addLane("peer lane appeared") })
	}
	return s
}

// laneWarmup keeps a fresh lane out of the send rotation until the far side
// has had time to find and subscribe to it.
const laneWarmup = 8 * time.Second

func (s *StripedTransport) addLane(why string) {
	if s.src == nil {
		return
	}
	s.lanesMu.Lock()
	if len(s.lanes) >= s.maxLanes {
		s.lanesMu.Unlock()
		return
	}
	l := s.src.NewLane()
	idx := len(s.lanes)
	s.lanes = append(s.lanes, l)
	s.readyAt = append(s.readyAt, time.Now().Add(laneWarmup))
	n := len(s.lanes)
	s.lanesMu.Unlock()
	s.attach(idx, l)
	utils.Infof("[STRIPE] +lane %d (%s), now %d lanes", idx, why, n)
	if err := l.Start(); err != nil {
		utils.Infof("[STRIPE] lane %d start: %v", idx, err)
	}
}

// attach wires lane idx: its receive side, and its send side - a pull source
// when the lane has a send clock of its own, a pump goroutine otherwise.
func (s *StripedTransport) attach(idx int, l Transport) {
	l.Receive(func(b []byte) { s.onLane(idx, b) })
	if p, ok := l.(FramePuller); ok {
		p.SetFrameSource(func(max int) [][]byte { return s.pull(idx, max) })
		if w, ok := l.(LaneWaker); ok {
			s.pumpMu.Lock()
			s.wakers = append(s.wakers, w)
			s.pumpMu.Unlock()
		}
		return
	}
	wake := make(chan struct{}, 1)
	s.pumpMu.Lock()
	s.pumps = append(s.pumps, wake)
	s.pumpMu.Unlock()
	go s.pump(idx, l, wake)
}

// pump feeds a lane that has no send clock: whatever is ready goes out at once.
func (s *StripedTransport) pump(idx int, l Transport, wake chan struct{}) {
	t := time.NewTicker(5 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-wake:
		case <-t.C:
		}
		for {
			frames := s.pull(idx, 64)
			for _, f := range frames {
				_ = l.Send(f)
			}
			if len(frames) < 64 {
				break
			}
		}
	}
}

func (s *StripedTransport) wakePumps() {
	s.pumpMu.Lock()
	for _, w := range s.pumps {
		select {
		case w <- struct{}{}:
		default:
		}
	}
	for _, w := range s.wakers {
		w.Wake()
	}
	s.pumpMu.Unlock()
}

// LaneCount reports how many lanes the stripe runs now.
func (s *StripedTransport) LaneCount() int {
	lanes, _ := s.snapshotLanes()
	return len(lanes)
}

func (s *StripedTransport) snapshotLanes() ([]Transport, []time.Time) {
	s.lanesMu.RLock()
	defer s.lanesMu.RUnlock()
	return s.lanes, s.readyAt
}

func (s *StripedTransport) Start() error {
	lanes, _ := s.snapshotLanes()
	for i, l := range lanes {
		s.attach(i, l)
	}
	var firstErr error
	started := 0
	for i, l := range lanes {
		if err := l.Start(); err != nil {
			utils.Debugf("[STRIPE] lane %d start: %v", i, err)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		started++
	}
	if started == 0 {
		return fmt.Errorf("striped: no lane started: %w", firstErr)
	}
	go s.ro.run(s.done)
	go s.ackLoop()
	go s.lossLoop()
	go s.statsLoop()
	if _, ok := s.src.(WatchSource); ok {
		go s.watchLoop()
	}
	if s.scale {
		go s.autoscaleLoop()
	}
	return nil
}

func (s *StripedTransport) Stop() error {
	s.stopOnce.Do(func() { close(s.done) })
	var wg sync.WaitGroup
	lanes, _ := s.snapshotLanes()
	for _, l := range lanes {
		wg.Add(1)
		go func(l Transport) { defer wg.Done(); _ = l.Stop() }(l)
	}
	wg.Wait()
	return nil
}

// Send queues a frame for the lanes. It never blocks: a full queue drops, and
// TCP above sees an ordinary loss.
func (s *StripedTransport) Send(data []byte) error { return s.send(data, false) }

// SendUrgent queues a frame ahead of the frames waiting in the queue
// (UrgentSender): a small packet a person waits for behind no download. A
// frame already being cut into pieces is finished first - the receiver puts
// a frame together from its pieces in a row - and so is it with the lanes.
func (s *StripedTransport) SendUrgent(data []byte) error { return s.send(data, true) }

func (s *StripedTransport) send(data []byte, urgent bool) error {
	if !s.IsConnected() {
		return fmt.Errorf("striped: no connected lane")
	}
	if len(data) == 0 {
		return nil
	}
	queued := s.snd.enqueue
	if urgent {
		queued = s.snd.enqueueUrgent
	}
	if !queued(data) {
		s.dropped.Add(1)
		return nil
	}
	s.accepted.Add(uint64(len(data)))
	s.wakePumps()
	return nil
}

// Backlog is how many bytes of frames still wait in the send queue or are
// currently in flight across the lanes (Backlogged). Including in-flight
// pieces lets BatchedTransport detect active downloads on SFU carriers
// (Telemost) where frames leave the local queue quickly and sit in flight.
func (s *StripedTransport) Backlog() int {
	q := &s.snd
	q.mu.Lock()
	defer q.mu.Unlock()
	inFlight := 0
	for _, f := range q.laneFly {
		if f > 0 {
			inFlight += f
		}
	}
	return q.queueBytes + inFlight*q.piece()
}

// CheapBytes reports true for high-bandwidth FEC-protected stripes (such as
// Telemost) where spending 30%+ CPU running default-level zstd on mostly
// incompressible TLS traffic hurts throughput more than the small savings.
func (s *StripedTransport) CheapBytes() bool { return s.fecOn }

// eligible reports whether lane i may carry stripe traffic now: connected,
// and watched by the far side (or, before the far side has said what it
// watches, past its warmup).
func (s *StripedTransport) eligible(i int, now time.Time) bool {
	lanes, readyAt := s.snapshotLanes()
	if i >= len(lanes) || !lanes[i].IsConnected() {
		return false
	}
	s.watchMu.Lock()
	watched := s.watched
	if now.Sub(s.watchAt) > 5*time.Second {
		watched = nil // stale or never heard: fall back to the warmup rule
	}
	s.watchMu.Unlock()
	if watched != nil {
		id, ok := lanes[i].(LaneIDer)
		return ok && watched[id.LaneID()]
	}
	return !now.Before(readyAt[i])
}

// pull is lane i's send clock asking for up to max frames.
func (s *StripedTransport) pull(i int, max int) [][]byte {
	if i >= maxStripeLanes || max <= 0 {
		return nil
	}
	now := time.Now()
	if !s.eligible(i, now) {
		return nil
	}
	out := s.snd.pull(i, max, now)
	if n := len(out); n > 0 {
		s.laneSent[i].Add(uint64(n))
	}
	return out
}

func (s *StripedTransport) Receive(cb func([]byte)) {
	s.cbMu.Lock()
	s.cb = cb
	s.cbMu.Unlock()
}

// deliverPiece runs on the reorder buffer's single delivery goroutine: it puts
// the pieces of a frame back together. gap says frames were skipped just
// before this one, which voids a half-assembled frame.
func (s *StripedTransport) deliverPiece(b []byte, gap bool) {
	if len(b) == 0 {
		return
	}
	flag, p := b[0], b[1:]
	if gap {
		s.asm = nil
	}
	if flag&pieceCont == 0 {
		if flag&pieceMore == 0 {
			s.deliver(p)
			return
		}
		s.asm = append(make([]byte, 0, 4*len(p)), p...)
		return
	}
	if s.asm == nil {
		return // the start of this frame was lost
	}
	s.asm = append(s.asm, p...)
	if flag&pieceMore == 0 {
		s.deliver(s.asm)
		s.asm = nil
	}
}

func (s *StripedTransport) deliver(b []byte) {
	s.cbMu.RLock()
	cb := s.cb
	s.cbMu.RUnlock()
	if cb != nil {
		cb(b)
	}
}

func (s *StripedTransport) onLane(lane int, b []byte) {
	if len(b) > stripeHeader && b[0] == stripeMagic {
		if lane >= 0 && lane < maxStripeLanes {
			s.laneRecv[lane].Add(1)
		}
		if s.fecOn {
			s.fec.keepPiece(binary.BigEndian.Uint32(b[1:5]), b[stripeHeader:], s.ro.pushRecovered)
		}
		s.ro.push(binary.BigEndian.Uint32(b[1:5]), binary.BigEndian.Uint32(b[5:9]), b[stripeHeader:])
		return
	}
	if len(b) > parityHeader && b[0] == stripeParityMagic {
		if s.fecOn {
			s.fec.takeParity(b, s.ro.pushRecovered)
		}
		return
	}
	if len(b) >= ackHeader && b[0] == stripeAckMagic {
		s.ackRecv.Add(1)
		if s.snd.onAck(b, time.Now()) {
			s.wakePumps()
		}
		return
	}
	if len(b) > 1 && b[0] == stripeCtlMagic {
		var m struct {
			Watch []string `json:"watch"`
		}
		if json.Unmarshal(b[1:], &m) == nil {
			w := make(map[string]bool, len(m.Watch))
			for _, id := range m.Watch {
				w[id] = true
			}
			s.watchMu.Lock()
			s.watched, s.watchAt = w, time.Now()
			s.watchMu.Unlock()
		}
		return
	}
	// Lane-level filler (keepalives) carries no stripe header; hand it up
	// untouched - the codec layer decodes it to nothing.
	s.deliver(b)
}

// ackLoop sends the receiver's state to the sender: every ackInterval while
// new pieces arrive, and at least every 4 intervals while a hole is open.
func (s *StripedTransport) ackLoop() {
	t := time.NewTicker(s.ackPeriod())
	defer t.Stop()
	var lastGen uint64
	var lastAt time.Time
	for {
		select {
		case <-s.done:
			return
		case now := <-t.C:
			if s.fecOn {
				s.fec.tick(s.ro.pushRecovered, now)
			}
			gen, holes, ok := s.ro.ackState()
			if !ok || (gen == lastGen && (!holes || now.Sub(lastAt) < 4*s.ackPeriod())) {
				continue
			}
			lastGen, lastAt = gen, now
			s.snd.setAck(s.ro.ackFrame())
			s.ackSent.Add(1)
			s.wakePumps()
		}
	}
}

// lossLoop catches what no ack reveals - the tail of a burst - by the
// retransmission timeout, and keeps the lanes' figures.
func (s *StripedTransport) lossLoop() {
	t := time.NewTicker(s.ackPeriod())
	defer t.Stop()
	for {
		select {
		case <-s.done:
			return
		case now := <-t.C:
			if s.snd.detectLoss(now) {
				s.wakePumps()
			}
			s.snd.tickLanes(now)
		}
	}
}

func (s *StripedTransport) IsConnected() bool {
	lanes, _ := s.snapshotLanes()
	for _, l := range lanes {
		if l.IsConnected() {
			return true
		}
	}
	return false
}

func (s *StripedTransport) Stats() TransportStats {
	var st TransportStats
	lanes, _ := s.snapshotLanes()
	for _, l := range lanes {
		ls := l.Stats()
		st.BytesSent += ls.BytesSent
		st.BytesReceived += ls.BytesReceived
		st.PacketsSent += ls.PacketsSent
		st.PacketsRecv += ls.PacketsRecv
		st.Reconnects += ls.Reconnects
		if ls.Uptime > st.Uptime {
			st.Uptime = ls.Uptime
		}
	}
	st.Connected = s.IsConnected()
	return st
}

// watchLoop tells the far side, every second and on every lane, which of its
// lanes we are subscribed to.
func (s *StripedTransport) watchLoop() {
	ws := s.src.(WatchSource)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-t.C:
		}
		ids := ws.Watching()
		if len(ids) == 0 {
			continue
		}
		body, _ := json.Marshal(map[string][]string{"watch": ids})
		frame := append([]byte{stripeCtlMagic}, body...)
		lanes, _ := s.snapshotLanes()
		for _, l := range lanes {
			if l.IsConnected() {
				_ = l.Send(frame)
			}
		}
	}
}

func (s *StripedTransport) statsLoop() {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-t.C:
		}
		up := 0
		lanes, _ := s.snapshotLanes()
		for _, l := range lanes {
			if l.IsConnected() {
				up++
			}
		}
		if s.healthDeadline > 0 && len(lanes) > 0 {
			if up == 0 {
				if s.allDeadSince.IsZero() {
					s.allDeadSince = time.Now()
				} else if time.Since(s.allDeadSince) > s.healthDeadline {
					utils.Debugf("[STRIPE] all %d lanes dead for %s, exiting", len(lanes), time.Since(s.allDeadSince).Round(time.Second))
					s.Stop()
					return
				}
			} else {
				s.allDeadSince = time.Time{}
			}
		}
		d, sk, late, buffered, gaps := s.ro.snapshot()
		loss, _ := s.uplinkLoss()
		s.watchMu.Lock()
		nw := len(s.watched)
		if time.Since(s.watchAt) > 5*time.Second {
			nw = -1
		}
		s.watchMu.Unlock()
		ss := s.snd.snapshot()
		var per []string
		for i := range lanes {
			if i >= maxStripeLanes {
				break
			}
			id := ""
			if li, ok := lanes[i].(LaneIDer); ok && len(li.LaneID()) >= 4 {
				id = li.LaneID()[:4]
			}
			dead := ""
			if ss.laneDead[i] {
				dead = " DEAD"
			}
			win := ""
			if ss.laneWin[i] > 0 {
				win = fmt.Sprintf(" win%.0f/fl%d/rtt%dms", ss.laneWin[i], ss.laneFlight[i], ss.laneRTT[i].Milliseconds())
			}
			per = append(per, fmt.Sprintf("%d:%s s%d/r%d loss%.0f%% pace%.0f%s%s", i, id, s.laneSent[i].Load(), s.laneRecv[i].Load(), ss.laneLoss[i]*100, ss.laneRate[i], win, dead))
		}
		utils.Packetf("[STRIPE] per-lane %s | arrival gaps 1:%d 2-3:%d 4-7:%d 8-15:%d 16-31:%d 32-63:%d 64-127:%d 128+:%d",
			strings.Join(per, " "), gaps[0], gaps[1], gaps[2], gaps[3], gaps[4], gaps[5], gaps[6], gaps[7])
		utils.Packetf("[STRIPE] farWatches=%d lanes up=%d/%d | rx delivered=%d skipped=%d late=%d buffered=%d acks=%d | tx pieces=%d rtx=%d (rto %d) dups=%d gaveUp=%d inflight=%d queue=%dKB/%dms codelDrop=%d sendDropped=%d acks=%d srtt=%s rto=%s | uplinkLoss=%.1f%% | parity=%d recovered=%d peer=%v fast=%d/%d",
			nw, up, len(lanes), d, sk, late, buffered, s.ackSent.Load(),
			ss.pieces, ss.rtx, ss.rtxTimeout, ss.dups, ss.gaveUp, ss.inflight, ss.queueBytes/1024, ss.queueDelay.Milliseconds(), ss.codelDrops, s.dropped.Load(), s.ackRecv.Load(),
			ss.srtt.Round(time.Millisecond), ss.rto.Round(time.Millisecond), loss*100, ss.parity, s.fec.made(), s.snd.fecKnownPeer(), ss.fast, ss.fastCopies)
	}
}

// uplinkLoss averages the lanes' reported uplink loss (ready lanes only).
func (s *StripedTransport) uplinkLoss() (float64, bool) {
	lanes, readyAt := s.snapshotLanes()
	now := time.Now()
	sum, n := 0.0, 0
	for i, l := range lanes {
		lr, ok := l.(LossReporter)
		if !ok || !l.IsConnected() || now.Before(readyAt[i]) {
			continue
		}
		sum += lr.UplinkLoss()
		n++
	}
	if n == 0 {
		return 0, false
	}
	return sum / float64(n), true
}

// autoscaleLoop adds a lane while the lanes cannot carry what is offered,
// and stops once a new lane no longer adds throughput.
//
// Saturated: the send queue stayed backed up (busyDelay) for most of a
// second, busySecs seconds in a row, while every lane was up, watched and
// full - past the SFU's ramp, not losing enough to back off, held back by
// its own rate. Only then is another lane what the link needs: lanes still
// ramping or losing much would only get a lane that ramps and loses too.
// A new pair of lanes joining costs every lane of the stripe 10-15 s of
// heavy loss (the SFU stops forwarding the existing streams for a while; a
// stranger joining the room does not do that), so only a long transfer
// earns one - busySecs is long, and a lane that did not pay off holds the
// count for reprobeAge. The far side mirrors the
// lane (LaneSource's grow hook); settle counts from the moment the far side
// watches it (its join takes seconds) and covers the SFU's ramp on the new
// stream, then the delivered rate tells whether it paid off. If the link is
// still saturated and the lane brought less than minGain, the link is at its
// ceiling (the phone's radio, the server's uplink) and nothing is added for
// reprobeAge. Lanes are never removed: an idle lane costs only its keepalive.
func (s *StripedTransport) autoscaleLoop() {
	const (
		sample     = 100 * time.Millisecond
		busyShare  = 0.5
		busySecs   = 15
		settle     = 15 * time.Second
		joinWait   = time.Minute
		minGain    = 1.15
		reprobeAge = 10 * time.Minute
	)
	t := time.NewTicker(sample)
	defer t.Stop()
	var (
		backed, samples int
		busy, secs      int
		hist            [5]uint64 // pieces delivered per second
		last            = s.snd.deliveredCount()
		probing         bool
		addedAt         time.Time
		watchedAt       time.Time
		ceilingAt       time.Time
		rateBefore      float64
	)
	kbs := func(pieces float64) float64 { return pieces * float64(stripePieceBytes) / 1000 }
	for {
		select {
		case <-s.done:
			return
		case <-t.C:
		}
		samples++
		if s.snd.backlogged() {
			backed++
		}
		if samples < int(time.Second/sample) {
			continue
		}
		now := time.Now()
		saturated := float64(backed) >= busyShare*float64(samples)
		backed, samples = 0, 0
		d := s.snd.deliveredCount()
		hist[secs%len(hist)] = d - last
		last = d
		secs++
		var sum uint64
		for _, v := range hist {
			sum += v
		}
		rate := float64(sum) / float64(min(secs, len(hist))) // pieces/s the far end got
		lanes, _ := s.snapshotLanes()
		if saturated && s.allLanesCarry(now) && s.snd.lanesFull(len(lanes), now) {
			busy++
		} else {
			busy = 0
		}
		if probing {
			if watchedAt.IsZero() && s.eligible(len(lanes)-1, now) {
				watchedAt = now
			}
			switch {
			case watchedAt.IsZero() && now.Sub(addedAt) > joinWait:
				probing = false
				utils.Infof("[STRIPE] lane %d: the far side never took it up", len(lanes)-1)
			case !watchedAt.IsZero() && now.Sub(watchedAt) >= settle:
				probing = false
				if gain := rate / math.Max(rateBefore, 1); saturated && gain < minGain {
					ceilingAt = now
					utils.Infof("[STRIPE] lane %d did not pay off (%.0f -> %.0f KB/s): staying at %d lanes for %s",
						len(lanes)-1, kbs(rateBefore), kbs(rate), len(lanes), reprobeAge)
				} else {
					utils.Infof("[STRIPE] lane %d: %.0f -> %.0f KB/s", len(lanes)-1, kbs(rateBefore), kbs(rate))
				}
			}
		}
		atCeiling := !ceilingAt.IsZero() && now.Sub(ceilingAt) < reprobeAge
		if !probing && !atCeiling && busy >= busySecs && len(lanes) < s.maxLanes {
			rateBefore, probing, addedAt, watchedAt, busy = rate, true, now, time.Time{}, 0
			s.addLane(fmt.Sprintf("saturated at %.0f KB/s", kbs(rate)))
		}
	}
}

// allLanesCarry reports whether every lane is up, watched by the far side and
// getting its pieces through.
func (s *StripedTransport) allLanesCarry(now time.Time) bool {
	lanes, _ := s.snapshotLanes()
	for i := range lanes {
		if !s.eligible(i, now) {
			return false
		}
	}
	return !s.snd.anyDead(len(lanes), now)
}

// sender is the sending half of the link: the queue of new frames, the
// pieces in flight, the retransmission queue and the ack waiting to go.
type sender struct {
	mu sync.Mutex

	queue      []queuedFrame // new frames, oldest first
	fast       []queuedFrame // those that go ahead of queue (enqueueUrgent)
	queueBytes int           // both queues
	cur        []byte        // the rest of the frame being cut into pieces
	curStarted bool
	curFast    bool // cur came from fast

	fastSent uint64 // pieces of urgent frames

	fastCopies uint64    // copies of those pieces on the other lanes (fastAgain)
	fastLostAt time.Time // one was found lost: the others are copied for a while
	fastTok    float64   // small packets that may be copied, fastPerSecond a second
	fastTokAt  time.Time
	// fastWarmUntil is while a flow that follows a pause is still in the SFU's worst seconds.
	lastPieceAt   time.Time
	fastWarmUntil time.Time

	codelFirstAbove time.Time
	codelDropping   bool
	codelDropNext   time.Time
	codelCount      int
	codelDrops      uint64

	seq       uint32 // last seq handed out
	low       uint32 // lowest seq not yet acked
	ring      []txEntry
	rtxQ      []uint32
	ack       []byte // the newest ack, waiting for a lane
	pieces    uint64
	rtx       uint64
	dupSent   uint64
	gaveUp    uint64
	delivered uint64 // pieces the far end acked
	rtxTime   uint64 // retransmissions caused by the timeout, not by acks

	laneTx  [maxStripeLanes]uint64 // transmissions per lane, in send order
	laneAck [maxStripeLanes]uint64 // highest of them known delivered
	// laneFly counts the pieces still in the ring whose last transmission
	// went out on each lane. laneTx-laneAck alone never comes down for a
	// lane whose pieces nobody acks: after a receiver that went away (a
	// client gone for hours while the exit's keepalives kept going out) it
	// stayed at the window for good and the lane never sent again, to the
	// next receiver either.
	laneFly [maxStripeLanes]int
	lane    [maxStripeLanes]laneState

	srtt, rttvar time.Duration
	minRTT       time.Duration
	minRTTAt     time.Time
	triesLogAt   time.Time

	// Per-stripe overrides of the Telemost-tuned defaults; see StripeOptions.
	pieceBytes int
	noDups     bool

	// Parity (striped_fec.go). fecOn: this side puts it out; fecPeer: an ack
	// said the receiver makes pieces out of it, and until then none goes.
	// fec is the group being made, fecQ parity waiting for a lane, fecMade
	// how many were made.
	fec     fecGroup
	fecQ    []parityFrame
	fecOn   bool
	fecPeer bool
	fecMade uint64

	rtoInit, rtoMin, rtoMax time.Duration // 0: the defaults
	codelTarget             time.Duration // 0: codelTarget
	codelInterval           time.Duration // 0: codelInterval
	giveUp                  time.Duration // 0: giveUpAfter
}

// piece is the most one piece carries on this stripe.
func (q *sender) piece() int {
	p := q.pieceBytes
	if p == 0 {
		p = stripePieceBytes
	}
	if q.fecOn {
		p = min(p, fecPieceBytes) // room in a lane packet for the parity's lengths
	}
	return p
}

type queuedFrame struct {
	b  []byte
	at time.Time
}

// txEntry is a piece in flight.
type txEntry struct {
	seq     uint32
	buf     []byte
	ok      bool  // sent and not yet acked
	queued  bool  // waiting in rtxQ
	dups    uint8 // spare-room copies sent since the last (re)send
	dupAt   time.Time
	lane    uint8
	laneIdx uint64 // laneTx[lane] when it last left
	flying  bool   // counted in laneFly[lane]
	at      time.Time
	born    time.Time // when it first left
	tries   uint8
	fec     bool // the far end made it out of parity (its ack said so)

	// A whole small frame sent ahead of the queue (flag pieceFast) is carried
	// by every lane while they lose (fastAgain): sentMask are the lanes that
	// carried it in the round going, rounds how many rounds went by.
	fast     bool
	sentMask uint64
	rounds   uint8
	lastCopy time.Time
	rep      bool // its first copy was paid for out of fastPerSecond
}

// txRingSize bounds the pieces in flight (about 2 s at 11 full lanes).
const txRingSize = 1 << 15

func (q *sender) init() {
	q.ring = make([]txEntry, txRingSize)
	// A random first seq, so a restarted sender is far from the window the
	// receiver still keeps for its previous run.
	q.seq = mrand.Uint32()
	q.low = q.seq + 1
}

// enqueue adds a frame to the send queue; false if the queue is full.
func (q *sender) enqueue(b []byte) bool {
	cp := append([]byte(nil), b...)
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.queueBytes+len(cp) > sendQueueLimit {
		return false
	}
	q.queue = append(q.queue, queuedFrame{b: cp, at: time.Now()})
	q.queueBytes += len(cp)
	return true
}

// enqueueUrgent adds a frame to go ahead of the send queue; false if the queue is full.
func (q *sender) enqueueUrgent(b []byte) bool {
	cp := append([]byte(nil), b...)
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.queueBytes+len(cp) > sendQueueLimit {
		return false
	}
	q.fast = append(q.fast, queuedFrame{b: cp, at: time.Now()})
	q.queueBytes += len(cp)
	return true
}

// setAck replaces the ack waiting to go out: acks are cumulative, only the
// newest one matters.
func (q *sender) setAck(b []byte) {
	q.mu.Lock()
	q.ack = b
	q.mu.Unlock()
}

// pull hands lane i up to max frames: the ack, retransmissions, new pieces.
func (q *sender) pull(i, max int, now time.Time) [][]byte {
	q.mu.Lock()
	defer q.mu.Unlock()
	var out [][]byte
	if q.ack != nil {
		out = append(out, q.ack)
		q.ack = nil
	}
	fec := q.fecOn && q.fecPeer
	par := 0 // parity pieces in out, which the lane's figures do not count
	if fec {
		q.fecFlush(now)
	}
	ls := &q.lane[i]
	if allowed := ls.allow(now); max-len(out) > allowed {
		max = len(out) + allowed
	}
	if ls.winOn {
		inflight := q.laneInflight(i)
		if room := ls.winRoom(inflight); max-len(out) > room {
			max = len(out) + room
		}
	}
	dead := ls.dead(now) && q.othersAlive(i, now)
	if dead {
		if now.Sub(ls.deliveredAt) < deadKeepWarm {
			// Keep the lane's stream going, with copies of what is in
			// flight: the SFU lets a stream through only up to what it has
			// carried lately, and a lane that falls silent for a few seconds
			// comes back into seconds of heavy loss. A copy that arrives may
			// fill a hole; the far end drops the rest.
			n := len(out)
			out = q.copies(i, max-1, now, out)
			ls.tokens -= float64(len(out) - n) // paced, but no loss is tracked on copies
		}
		if now.Sub(ls.probeAt) < 100*time.Millisecond {
			return out
		}
		ls.probeAt = now
		max = len(out) + 1 // one new piece: if it arrives, the lane is back
	}
	start := len(out)
	if fec && !dead {
		out, par = q.fecTake(i, max, now, out)
	}
	copies := 0
	if !dead && len(out) < max {
		// Small packets in flight, on this lane too while the lanes lose: before the data.
		n := len(out)
		out = q.fastAgain(i, max, now, out)
		copies = len(out) - n
	}
	if !dead && len(q.rtxQ) > 0 {
		// Resend on another lane than the one that lost it when there is
		// one: losses come in bursts, and the lane may still be in one.
		others := q.othersAlive(i, now)
		keep := q.rtxQ[:0]
		for _, sq := range q.rtxQ {
			e := &q.ring[sq%txRingSize]
			if !e.ok || e.seq != sq || !e.queued {
				continue
			}
			// ...but not for long: the others may be failing too.
			mine := others && int(e.lane) == i && now.Sub(e.at) < 2*q.rto()
			if len(out) >= max || mine {
				keep = append(keep, sq)
				continue
			}
			e.queued = false
			if e.tries < 255 {
				e.tries++
			}
			e.dups = 0
			if e.tries == 4 && now.Sub(q.triesLogAt) > time.Second {
				q.triesLogAt = now
				utils.Debugf("[STRIPE] seq %d: 4th send, now on lane %d (was lane %d, %s ago)", sq, i, e.lane, now.Sub(e.at).Round(time.Millisecond))
			}
			q.stamp(e, i, now)
			if e.fast {
				e.rounds, e.sentMask = 1, 1<<i // the other lanes carry it again from this send
			}
			q.rtx++
			out = append(out, e.buf)
		}
		q.rtxQ = keep
	}
	for len(out) < max {
		if q.seq+1-q.low >= txRingSize {
			break // the ring is full of pieces in flight
		}
		p := q.nextPiece(now)
		if p == nil {
			break
		}
		q.seq++
		buf := make([]byte, stripeHeader+len(p))
		buf[0] = stripeMagic
		binary.BigEndian.PutUint32(buf[1:5], q.seq)
		binary.BigEndian.PutUint32(buf[5:9], q.low)
		copy(buf[stripeHeader:], p)
		e := &q.ring[q.seq%txRingSize]
		*e = txEntry{seq: q.seq, buf: buf, ok: true, tries: 1, born: now, sentMask: 1 << i, lastCopy: now}
		if buf[stripeHeader]&pieceFast != 0 {
			e.fast, e.rounds = true, 1
		}
		q.stamp(e, i, now)
		q.pieces++
		if now.Sub(q.lastPieceAt) > paceIdle {
			q.fastWarmUntil = now.Add(fastWarm) // traffic after a pause: the SFU ramps, and drops the most
		}
		q.lastPieceAt = now
		if q.curFast {
			q.fastSent++
		}
		out = append(out, buf)
		if fec {
			q.fecAdd(buf, i, now)
		}
	}
	if fec && len(out) < max {
		// A group closed by the pieces just pulled: its parity follows them
		// at once where the tick has room.
		var n int
		out, n = q.fecTake(i, max, now, out)
		par += n
	}
	if len(out) < max && !dead && dupOn && !q.noDups {
		out = q.duplicates(i, max, now, out)
	}
	// Held back: everything the tick allowed went out - by the pace or, at
	// the ceiling, by the lane's clock.
	ls.sentN(len(out)-start, len(out) >= max, now)
	if copies > 0 {
		// Copies of small packets are never found lost: left in the lane's
		// figures they would water its loss down.
		ls.sent -= uint64(copies)
		ls.wSent -= copies
		ls.unanswered -= copies
	}
	if par > 0 {
		// Parity is never found lost: left in the lane's figures it would
		// water its loss down.
		ls.sent -= uint64(par)
		ls.wSent -= par
	}
	return out
}

const (
	// fastLoss is a lane's loss above which a small packet in flight goes out on every lane; the
	// SFU drops half of what a lane carries in its first seconds, and next to nothing once warmed up.
	fastLoss = 0.25
	// fastLossMemory is how long after a small packet was found lost the others keep being copied.
	fastLossMemory = 3 * time.Second
	// fastWarm is how long after a pause of paceIdle (the SFU's ramp follows one) small packets are
	// copied whatever the lanes say: they have lost nothing yet as far as they know.
	fastWarm = 3 * time.Second
	// A small packet not acked is carried by every lane again after a round trip's half (40-80 ms),
	// fastMaxRounds rounds at most; the timeout takes over from there.
	fastMaxRounds = 4
	fastStepMin   = 40 * time.Millisecond
	fastStepMax   = 80 * time.Millisecond
	// fastPerSecond small packets a second are copied at all: the ACKs of a download are small
	// packets too, and a stream of them is not sent three times over.
	fastPerSecond = 24.0
	// fastScan is how far back from the newest piece a lane looks for small packets in flight.
	fastScan = 256
)

// fastStep is how long a round of copies may take to come back before the next goes out.
func (q *sender) fastStep() time.Duration {
	d := q.srtt / 2
	if d < fastStepMin {
		d = fastStepMin
	}
	if d > fastStepMax {
		d = fastStepMax
	}
	return d
}

// fastLossy reports whether the lanes are losing enough for a small packet to
// go out on every lane: a lane that reports it, or one that lost a small packet
// these last seconds.
func (q *sender) fastLossy(now time.Time) bool {
	if now.Sub(q.fastLostAt) < fastLossMemory || now.Before(q.fastWarmUntil) {
		return true
	}
	for i := range q.lane {
		if l := &q.lane[i]; l.started && !l.lossAt.IsZero() && now.Sub(l.lossAt) <= 2*time.Second && l.loss > fastLoss {
			return true
		}
	}
	return false
}

// fastTokens is what is left of this second's copies (fastPerSecond).
func (q *sender) fastTokens(now time.Time) float64 {
	if q.fastTokAt.IsZero() {
		q.fastTok, q.fastTokAt = fastPerSecond, now // it starts full
	}
	q.fastTok = math.Min(fastPerSecond, q.fastTok+fastPerSecond*now.Sub(q.fastTokAt).Seconds())
	q.fastTokAt = now
	return q.fastTok
}

// fastAgain sends lane i's copy of the small packets in flight: whole frames sent ahead of the
// queue (SendUrgent). One lane loses half of what it carries in the SFU's first seconds, and a
// piece a person waits for was sent again only by the timeout, half a second or more later. So
// every lane carries it, and after fastStep without its ack, once more, fastMaxRounds rounds at
// most; a few lane packets a second against pings of a second. The first copy of a packet is
// paid for out of fastPerSecond.
func (q *sender) fastAgain(i, max int, now time.Time, out [][]byte) [][]byte {
	if len(out) >= max || !q.fastLossy(now) {
		return out
	}
	tok := q.fastTokens(now)
	for n, x := 0, q.seq+1; seqBefore(q.low, x) && len(out) < max && n < fastScan; n++ {
		x--
		e := &q.ring[x%txRingSize]
		if !e.ok || e.seq != x || !e.fast || e.queued {
			continue
		}
		if e.sentMask&(1<<i) != 0 {
			if e.rounds >= fastMaxRounds || now.Sub(e.at) < q.fastStep() {
				continue // this lane carried it in the round going; the next is not due yet
			}
			e.sentMask, e.at = 0, now // a new round: every lane carries it once more
			e.rounds++
		}
		if !e.rep {
			if tok < 1 {
				continue
			}
			tok--
			e.rep = true
		}
		e.sentMask |= 1 << i
		e.lastCopy = now
		q.fastCopies++
		q.dupSent++
		out = append(out, e.buf)
	}
	q.fastTok = tok
	return out
}

// duplicates fills a tick's spare room with second copies of pieces whose ack
// is overdue, oldest first, on another lane than the first copy. A lane
// always has its clock's worth of packets to send; when the data does not use
// them they carry nothing but filler. Spent on early copies they repair a
// loss a timeout sooner where no later piece of the same lane would reveal
// it - the tail of a burst, a lane that went quiet - and while the SFU drops
// the most, in the first seconds of traffic, a lost resend costs less. They
// stop by themselves once the data fills the lanes.
func (q *sender) duplicates(i, max int, now time.Time, out [][]byte) [][]byte {
	if q.srtt == 0 {
		return out // no round trip known yet: nothing is overdue
	}
	if q.lane[i].lossAvg > paceGrowLoss {
		// A lane that is losing has no spare room: what it sends over what
		// the SFU passes is dropped, and a copy dropped has cost a piece
		// of data its turn.
		return out
	}
	overdue := q.srtt * 5 / 4
	if overdue < 40*time.Millisecond {
		overdue = 40 * time.Millisecond
	}
	scanned := 0
	for x := q.low; seqBefore(x, q.seq+1) && len(out) < max && scanned < 512; x++ {
		scanned++
		e := &q.ring[x%txRingSize]
		if !e.ok || e.seq != x || e.queued || e.dups > 0 || int(e.lane) == i || now.Sub(e.at) < overdue {
			continue
		}
		e.dups, e.dupAt = e.dups+1, now
		q.dupSent++
		out = append(out, e.buf)
	}
	return out
}

// copies fills a dead lane's tick with pieces in flight on other lanes, each
// at most once a round trip (deadKeepWarm).
func (q *sender) copies(i, max int, now time.Time, out [][]byte) [][]byte {
	gap := q.srtt
	if gap < 40*time.Millisecond {
		gap = 40 * time.Millisecond
	}
	scanned := 0
	for x := q.low; seqBefore(x, q.seq+1) && len(out) < max && scanned < 2048; x++ {
		scanned++
		e := &q.ring[x%txRingSize]
		if !e.ok || e.seq != x || e.queued || int(e.lane) == i || now.Sub(e.at) < gap || (e.dups > 0 && now.Sub(e.dupAt) < gap) {
			continue
		}
		if e.dups < 255 {
			e.dups++
		}
		e.dupAt = now
		q.dupSent++
		out = append(out, e.buf)
	}
	return out
}

// deadKeepWarm is how long after its last delivery a dead lane keeps sending
// copies (above); after that it only probes.
const deadKeepWarm = 8 * time.Second

// dupOn: STRIPE_DUP=0 turns the spare-room copies off.
var dupOn = os.Getenv("STRIPE_DUP") != "0"

// othersAlive reports whether some lane other than i is carrying traffic.
func (q *sender) othersAlive(i int, now time.Time) bool {
	for j := range q.lane {
		if j != i && q.lane[j].started && !q.lane[j].deliveredAt.IsZero() && !q.lane[j].dead(now) {
			return true
		}
	}
	return false
}

func (q *sender) stamp(e *txEntry, lane int, now time.Time) {
	q.land(e)
	q.laneTx[lane]++
	q.laneFly[lane]++
	e.lane, e.laneIdx, e.at, e.flying = uint8(lane), q.laneTx[lane], now, true
}

// land takes a piece off its lane's count: acked, given up or about to be
// resent.
func (q *sender) land(e *txEntry) {
	if e.flying {
		q.laneFly[e.lane]--
		e.flying = false
	}
}

// laneInflight is how much of lane i's window is taken: its transmissions
// not known delivered, but no more than the pieces really in flight on it.
func (q *sender) laneInflight(i int) int {
	return min(int(q.laneTx[i]-q.laneAck[i]), q.laneFly[i])
}

// nextPiece cuts the next piece ([flag][bytes]) off the queue.
func (q *sender) nextPiece(now time.Time) []byte {
	if q.cur == nil {
		f, fast, ok := q.dequeue(now)
		if !ok {
			return nil
		}
		q.cur, q.curStarted, q.curFast = f, false, fast
	}
	n := len(q.cur)
	if n > q.piece() {
		n = q.piece()
	}
	flag := byte(0)
	if q.curStarted {
		flag |= pieceCont
	}
	if n < len(q.cur) {
		flag |= pieceMore
	} else if q.curFast {
		flag |= pieceFast // the whole frame, in one piece
	}
	p := make([]byte, 1+n)
	p[0] = flag
	copy(p[1:], q.cur[:n])
	q.cur, q.curStarted = q.cur[n:], true
	if len(q.cur) == 0 {
		q.cur = nil
	}
	return p
}

// dequeue takes the frame that goes next: one of the fast ones (they left
// the batcher ahead of its data) before any other. Else the oldest, dropping
// at the head as CoDel (RFC 8289) says when frames have waited too long for
// too long. A fast frame is gone before it could stand in a queue; CoDel is
// left to the data.
func (q *sender) dequeue(now time.Time) (b []byte, fast, ok bool) {
	if len(q.fast) > 0 {
		f := q.fast[0]
		q.fast[0] = queuedFrame{}
		q.fast = q.fast[1:]
		q.queueBytes -= len(f.b)
		return f.b, true, true
	}
	for len(q.queue) > 0 {
		f := q.queue[0]
		q.queue[0] = queuedFrame{}
		q.queue = q.queue[1:]
		q.queueBytes -= len(f.b)
		if q.codelShouldDrop(now.Sub(f.at), now) {
			q.codelDrops++
			continue
		}
		return f.b, false, true
	}
	q.codelFirstAbove = time.Time{}
	q.codelDropping = false
	return nil, false, false
}

func (q *sender) codelShouldDrop(sojourn time.Duration, now time.Time) bool {
	okToDrop := false
	if sojourn < q.cTarget() || q.queueBytes < 2*q.piece() {
		q.codelFirstAbove = time.Time{}
	} else if q.codelFirstAbove.IsZero() {
		q.codelFirstAbove = now.Add(q.cInterval())
	} else if !now.Before(q.codelFirstAbove) {
		okToDrop = true
	}
	if q.codelDropping {
		if !okToDrop {
			q.codelDropping = false
			return false
		}
		if !now.Before(q.codelDropNext) {
			q.codelCount++
			q.codelDropNext = q.codelControl(q.codelDropNext)
			return true
		}
		return false
	}
	if okToDrop {
		q.codelDropping = true
		if q.codelCount > 2 && now.Sub(q.codelDropNext) < 16*q.cInterval() {
			q.codelCount -= 2
		} else {
			q.codelCount = 1
		}
		q.codelDropNext = q.codelControl(now)
		return true
	}
	return false
}

func (q *sender) codelControl(t time.Time) time.Time {
	return t.Add(time.Duration(float64(q.cInterval()) / math.Sqrt(float64(q.codelCount))))
}

// onAck applies an ack; true if it queued retransmissions.
func (q *sender) onAck(b []byte, now time.Time) bool {
	cum := binary.BigEndian.Uint32(b[1:5])
	hi := binary.BigEndian.Uint32(b[5:9])
	n := int(b[9])
	if len(b) < ackHeader+6*n {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	// Only an ack about the pieces of this run counts; one left over from
	// before a restart (ours or the receiver's) describes other seqs.
	inflight := int64(q.seq + 1 - q.low)
	if d := int64(int32(cum - q.low)); d < -txRingSize || d > inflight {
		return false
	}
	if d := int64(int32(hi - q.low)); d < -txRingSize-1 || d >= inflight {
		return false
	}
	// The trailer, if the receiver sends one (ackFrame): it makes lost pieces
	// out of parity, and names the pieces it made out since the last ack.
	if t := ackHeader + 6*n; len(b) >= t+3 && b[t] == stripeFecAckMagic {
		q.fecPeer = b[t+1]&fecAckParity != 0
		for r := 0; r < int(b[t+2]); r++ {
			at := t + 3 + 6*r
			if len(b) < at+6 {
				break
			}
			sq := binary.BigEndian.Uint32(b[at:])
			for end := sq + uint32(binary.BigEndian.Uint16(b[at+4:])); sq < end; sq++ {
				if e := &q.ring[sq%txRingSize]; e.ok && e.seq == sq {
					e.fec = true
				}
			}
		}
	}
	var sample time.Duration
	acked := func(sq uint32) {
		e := &q.ring[sq%txRingSize]
		if !e.ok || e.seq != sq {
			return
		}
		e.ok, e.buf = false, nil
		q.land(e)
		q.delivered++
		if e.fec {
			// Made out at the far end from parity: delivered, and lost on the
			// wire all the same - the lane's figures keep that.
			q.lane[e.lane].lostOne()
			return
		}
		if e.fast && e.lastCopy.After(e.born) {
			// The other lanes carried it too before its ack (fastAgain). Which
			// of them got it through is not known: each is alive, none is
			// measured for loss, and the round trip is the first round's only -
			// its copies left with the original.
			for j := range q.lane {
				if q.lane[j].started && e.sentMask&(1<<j) != 0 {
					q.lane[j].got(now)
				}
			}
			if e.tries == 1 && e.rounds == 1 {
				if d := now.Sub(e.at); sample == 0 || d < sample {
					sample = d
				}
			}
			return
		}
		d := now.Sub(e.at)
		// Which copy came in is unknown when there were several: a resent
		// piece acked sooner than a round trip after the resend came in on
		// its earlier copy, and crediting its lane with the resend would make
		// every piece sent there since then look lost. A piece that also went
		// out as a spare-room copy may have arrived on either lane.
		// An ack sooner than a round trip after the copy left came in on the
		// original.
		original := e.dups == 0 || now.Sub(e.dupAt) < q.minRTT*7/8
		if original && (e.tries == 1 || d >= q.minRTT*7/8) {
			q.lane[e.lane].got(now)
			if e.laneIdx > q.laneAck[e.lane] {
				q.laneAck[e.lane] = e.laneIdx
			}
		}
		if e.tries == 1 && original && (sample == 0 || d < sample) {
			sample = d
		}
		if e.tries == 1 && original {
			q.lane[e.lane].winSample(d, now)
		}
	}
	for ; seqBefore(q.low, cum); q.low++ {
		acked(q.low)
	}
	x := q.low
	if seqBefore(x, cum) {
		x = cum
	}
	for r := 0; r <= n && !seqBefore(hi, x); r++ {
		end := hi + 1 // the end of the received stretch before run r
		var runEnd uint32
		if r < n {
			start := binary.BigEndian.Uint32(b[ackHeader+6*r:])
			cnt := uint32(binary.BigEndian.Uint16(b[ackHeader+6*r+4:]))
			end, runEnd = start, start+cnt
		}
		for ; seqBefore(x, end); x++ {
			acked(x)
		}
		if r < n && seqBefore(x, runEnd) {
			x = runEnd
		}
	}
	if sample > 0 {
		q.rttSample(sample)
	}
	return q.detectLocked(now)
}

func (q *sender) rttSample(d time.Duration) {
	if now := time.Now(); q.minRTT == 0 || d < q.minRTT || now.Sub(q.minRTTAt) > 10*time.Second {
		q.minRTT, q.minRTTAt = d, now
	}
	if q.srtt == 0 {
		q.srtt, q.rttvar = d, d/2
		return
	}
	dev := q.srtt - d
	if dev < 0 {
		dev = -dev
	}
	q.rttvar = (3*q.rttvar + dev) / 4
	q.srtt = (7*q.srtt + d) / 8
}

// rto is the link's retransmission timeout: a piece neither acked nor shown
// lost by its lane after this long is sent again.
func (q *sender) rto() time.Duration {
	lo, hi := 50*time.Millisecond, 2*time.Second
	if q.rtoMin > 0 {
		lo = q.rtoMin
	}
	if q.rtoMax > 0 {
		hi = q.rtoMax
	}
	if q.srtt == 0 {
		if q.rtoInit > 0 {
			return q.rtoInit
		}
		return 500 * time.Millisecond
	}
	r := q.srtt + 4*q.rttvar + 2*ackInterval
	if r < lo {
		r = lo
	}
	if r > hi {
		r = hi
	}
	return r
}

func (q *sender) detectLoss(now time.Time) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.detectLocked(now)
}

// detectLocked queues every piece in flight that its lane shows lost, or
// that has waited longer than the timeout (doubled once it has been resent:
// a lost resend should not cost the stream hundreds of milliseconds more).
func (q *sender) detectLocked(now time.Time) bool {
	rto := q.rto()
	added := false
	for x := q.low; seqBefore(x, q.seq+1); x++ {
		e := &q.ring[x%txRingSize]
		if !e.ok || e.seq != x {
			continue
		}
		if now.Sub(e.born) > max(q.giveUp, giveUpAfter*btoi(q.giveUp == 0)) {
			// Nobody has acked it for this long: the receiver skipped the
			// hole long ago, or is gone. Resending it forever would only
			// keep the lanes busy and the ring full.
			e.ok, e.buf, e.queued = false, nil, false
			q.land(e)
			q.gaveUp++
			continue
		}
		if e.queued {
			continue
		}
		byLane := q.laneAck[e.lane] > e.laneIdx+laneReorderSlack
		if !byLane {
			wait := rto << min(max(int(e.tries)-1, 0), 1)
			if now.Sub(e.at) < wait {
				continue
			}
			q.rtxTime++
		}
		q.lane[e.lane].lostOne()
		if e.fast {
			q.fastLostAt = now // the lanes lose small packets too: copy the next ones
		}
		e.queued = true
		q.rtxQ = append(q.rtxQ, x)
		added = true
	}
	// What was given up on or acked out of order no longer holds the window.
	for seqBefore(q.low, q.seq+1) {
		if e := &q.ring[q.low%txRingSize]; e.ok && e.seq == q.low {
			break
		}
		q.low++
	}
	return added
}

// giveUpAfter is how long the sender keeps resending a piece: longer than the
// receiver waits on a hole (holeDeadline), so a live receiver has given up
// on it first.
var giveUpAfter = holeDeadline + 3*time.Second

// tickLanes rolls the lanes' loss figures.
func (q *sender) tickLanes(now time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i := range q.lane {
		q.lane[i].tick(now)
	}
}

// backlogged reports whether new data is waiting longer than CoDel's target.
// deliveredCount is how many pieces the far end has acked so far.
func (q *sender) deliveredCount() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.delivered
}

// lanesFull reports whether the first n lanes all carry what the SFU lets
// them (laneState.full) - full, not struggling. Without pacing there is no
// telling: always true.
func (q *sender) lanesFull(n int, now time.Time) bool {
	if !pacingOn {
		return true
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for i := 0; i < n && i < len(q.lane); i++ {
		if !q.lane[i].full(now) {
			return false
		}
	}
	return true
}

// anyDead reports whether one of the first n lanes sends into nothing.
func (q *sender) anyDead(n int, now time.Time) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i := 0; i < n && i < len(q.lane); i++ {
		if q.lane[i].dead(now) {
			return true
		}
	}
	return false
}

// backlogged: the lanes are not keeping up - the oldest frame in the queue
// has waited busyDelay (lanes that keep up take everything within a tick or
// two).
func (q *sender) backlogged() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.queue) > 0 && time.Since(q.queue[0].at) >= busyDelay
}

const busyDelay = 30 * time.Millisecond

type senderStats struct {
	pieces, rtx, rtxTimeout, codelDrops, dups, gaveUp, parity, fast, fastCopies uint64
	inflight, queueBytes                                                        int
	queueDelay, srtt, rto                                                       time.Duration
	laneLoss, laneRate                                                          [maxStripeLanes]float64
	laneDead                                                                    [maxStripeLanes]bool
	laneWin                                                                     [maxStripeLanes]float64
	laneFlight                                                                  [maxStripeLanes]int
	laneRTT                                                                     [maxStripeLanes]time.Duration
}

func (q *sender) snapshot() senderStats {
	q.mu.Lock()
	defer q.mu.Unlock()
	st := senderStats{pieces: q.pieces, rtx: q.rtx, rtxTimeout: q.rtxTime, codelDrops: q.codelDrops, dups: q.dupSent, gaveUp: q.gaveUp, parity: q.fecMade, fast: q.fastSent, fastCopies: q.fastCopies,
		inflight: int(q.seq + 1 - q.low), queueBytes: q.queueBytes, srtt: q.srtt, rto: q.rto()}
	for i := range q.lane {
		st.laneLoss[i], st.laneRate[i], st.laneDead[i] = q.lane[i].loss, q.lane[i].rate, q.lane[i].dead(time.Now())
		st.laneWin[i], st.laneFlight[i], st.laneRTT[i] = q.lane[i].win, q.laneInflight(i), q.lane[i].lrtt
	}
	if len(q.queue) > 0 {
		st.queueDelay = time.Since(q.queue[0].at)
	}
	return st
}

// reorderBuffer delivers frames in seq order. Frames sit in a ring indexed by
// seq; a hole is given up on once the frame right after it has waited longer
// than holeDeadline. It also keeps what the ack reports.
type reorderBuffer struct {
	mu      sync.Mutex
	started bool
	next    uint32
	hi      uint32 // highest seq seen
	gen     uint64 // bumped by every new piece
	ring    []reorderSlot
	count   int
	hole    time.Duration // 0: holeDeadline
	out     chan reorderOut
	done    <-chan struct{} // closed when the stripe stops: the delivery goroutine ends and a full out no longer blocks
	gapNext bool
	fec     bool     // this receiver makes pieces out of parity: its acks say so (striped_fec.go)
	fecRec  []uint32 // the pieces it made out, for the next ack to name

	delivered, skipped, late uint64
	gaps                     [8]uint64 // runs of seqs jumped over on arrival: 1, 2-3, 4-7, ... 128+
}

type reorderSlot struct {
	seq  uint32
	data []byte
	at   time.Time
	ok   bool
	fec  bool // made out of parity, not received
	fed  bool // handed up the moment it came (pieceFast): not again when its turn comes
}

const reorderWindow = txRingSize

// reorderOut is one in-order frame; gap says seqs were skipped just before it.
type reorderOut struct {
	b   []byte
	gap bool
}

// newReorderBuffer delivers the in-order frames from its own goroutine until done is closed (nil: never), which
// is the stripe's Stop: without it the goroutine, and the stripe it holds, outlived every stripe.
func newReorderBuffer(deliver func([]byte, bool), done <-chan struct{}) *reorderBuffer {
	r := &reorderBuffer{ring: make([]reorderSlot, reorderWindow), out: make(chan reorderOut, 8192), done: done}
	go func() {
		for {
			select {
			case o := <-r.out:
				deliver(o.b, o.gap)
			case <-done:
				return
			}
		}
	}()
	return r
}

func seqBefore(a, b uint32) bool { return int32(a-b) < 0 }

// push files piece seq; low is the sender's lowest unacknowledged seq.
func (r *reorderBuffer) push(seq, low uint32, data []byte) { r.file(seq, low, data, false) }

// pushRecovered is push for a piece made out of parity (striped_fec.go). It
// counts as arrived as far as the sender's ack is concerned, and the ack
// names it as made out, so that the sender counts it lost on the wire.
func (r *reorderBuffer) pushRecovered(seq, low uint32, data []byte) { r.file(seq, low, data, true) }

func (r *reorderBuffer) file(seq, low uint32, data []byte, fec bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if !r.started {
		r.started = true
		r.startAt(seq, low)
	}
	r.gen++ // even a duplicate or a late piece: the sender should hear we have it
	if d := int32(seq - r.next); d >= 2*reorderWindow || d < -reorderWindow {
		// Nowhere near the window: the sender restarted (each run starts at
		// a random seq). Start over at its new position.
		r.resyncLocked(seq, low)
	}
	if seqBefore(seq, r.next) {
		r.late++
		return
	}
	// Too far ahead for the window: give up on the oldest holes.
	for seq-r.next >= reorderWindow {
		r.skipToLocked(r.lowestLocked(seq))
	}
	sl := &r.ring[seq%reorderWindow]
	if sl.ok && sl.seq == seq {
		return // duplicate
	}
	*sl = reorderSlot{seq: seq, data: data, at: now, ok: true, fec: fec}
	if fec && len(r.fecRec) < 8192 {
		r.fecRec = append(r.fecRec, seq)
	}
	r.count++
	if data[0]&pieceFast != 0 && data[0]&(pieceCont|pieceMore) == 0 {
		// A whole frame the sender put ahead of its queue (SendUrgent), and it
		// waits for no hole here either: the tunnel carries IP packets, which
		// need no order between them. It stays filed for its seq - the ack
		// reports it, parity is made with it - and is not handed up twice.
		sl.fed = true
		r.delivered++
		select {
		case r.out <- reorderOut{b: data}:
		case <-r.done:
		}
	}
	if seqBefore(r.hi, seq) {
		if g := seq - r.hi - 1; g > 0 {
			b := 0
			for g > 1 && b < len(r.gaps)-1 {
				g >>= 1
				b++
			}
			r.gaps[b]++
		}
		r.hi = seq
	}
	r.drainLocked()
}

func (r *reorderBuffer) resyncLocked(seq, low uint32) {
	utils.Infof("[STRIPE] peer restarted (seq %d, expected %d): starting over", seq, r.next)
	for i := range r.ring {
		r.ring[i] = reorderSlot{}
	}
	r.count, r.gapNext = 0, true
	r.startAt(seq, low)
}

// startAt begins the stream at the sender's low mark, so pieces it sent
// before the first one that got here are still waited for.
func (r *reorderBuffer) startAt(seq, low uint32) {
	r.next = seq
	if d := seq - low; d < reorderWindow/2 {
		r.next = low
	}
	r.hi = r.next - 1
}

func (r *reorderBuffer) drainLocked() {
	for r.count > 0 {
		sl := &r.ring[r.next%reorderWindow]
		if !sl.ok || sl.seq != r.next {
			return
		}
		b := sl.data
		fed := sl.fed
		*sl = reorderSlot{}
		r.count--
		r.next++
		if fed {
			continue // handed up when it arrived
		}
		r.delivered++
		select {
		case r.out <- reorderOut{b: b, gap: r.gapNext}:
		case <-r.done:
			// The stripe stopped: nobody delivers any more, and a full out must not hold the lock.
			return
		}
		r.gapNext = false
	}
}

// lowestLocked returns the lowest buffered seq at or after next, or limit if
// nothing is buffered before it.
func (r *reorderBuffer) lowestLocked(limit uint32) uint32 {
	for s := r.next; seqBefore(s, limit); s++ {
		if sl := &r.ring[s%reorderWindow]; sl.ok && sl.seq == s {
			return s
		}
	}
	return limit
}

func (r *reorderBuffer) skipToLocked(s uint32) {
	if seqBefore(r.next, s) {
		r.skipped += uint64(s - r.next)
		r.gapNext = true
		r.next = s
		r.gen++
	}
	r.drainLocked()
}

func (r *reorderBuffer) run(done chan struct{}) {
	t := time.NewTicker(5 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-done:
			return
		case <-t.C:
		}
		r.mu.Lock()
		for r.count > 0 {
			low := r.lowestLocked(r.next + reorderWindow)
			waited := time.Since(r.ring[low%reorderWindow].at)
			if waited <= max(r.hole, holeDeadline*btoi(r.hole == 0)) {
				break
			}
			utils.Infof("[STRIPE] gave up on %d piece(s) from seq %d after %s", low-r.next, r.next, waited.Round(time.Millisecond))
			r.skipToLocked(low)
		}
		r.mu.Unlock()
	}
}

// ackState reports the change counter and whether a hole is open.
func (r *reorderBuffer) ackState() (gen uint64, holes, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gen, r.count > 0, r.started
}

// ackFrame builds an ack of the current state (see the wire formats).
func (r *reorderBuffer) ackFrame() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	hi := r.hi
	if seqBefore(hi, r.next) {
		hi = r.next - 1
	}
	b := make([]byte, ackHeader, ackHeader+6*8)
	b[0] = stripeAckMagic
	binary.BigEndian.PutUint32(b[1:5], r.next)
	n := 0
	for s := r.next; seqBefore(s, hi); {
		if sl := &r.ring[s%reorderWindow]; sl.ok && sl.seq == s {
			s++
			continue
		}
		if n == ackMaxRuns {
			hi = s - 1 // report no further than the runs listed
			break
		}
		start := s
		for seqBefore(s, hi) && s-start < math.MaxUint16 {
			if sl := &r.ring[s%reorderWindow]; sl.ok && sl.seq == s {
				break
			}
			s++
		}
		b = binary.BigEndian.AppendUint32(b, start)
		b = binary.BigEndian.AppendUint16(b, uint16(s-start))
		n++
	}
	binary.BigEndian.PutUint32(b[5:9], hi)
	b[9] = byte(n)
	if r.fec {
		// The trailer (striped_fec.go): this receiver makes pieces out of
		// parity, and names those it made out since the last ack.
		t := []byte{stripeFecAckMagic, fecAckParity, 0}
		for i := 0; i < len(r.fecRec) && t[2] < 255; {
			j := i + 1
			for j < len(r.fecRec) && r.fecRec[j] == r.fecRec[j-1]+1 && j-i < 65535 {
				j++
			}
			t = binary.BigEndian.AppendUint32(t, r.fecRec[i])
			t = binary.BigEndian.AppendUint16(t, uint16(j-i))
			t[2]++
			i = j
		}
		b = append(b, t...)
	}
	r.fecRec = r.fecRec[:0]
	return b
}

func (r *reorderBuffer) snapshot() (delivered, skipped, late uint64, buffered int, gaps [8]uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.delivered, r.skipped, r.late, r.count, r.gaps
}

func btoi(b bool) time.Duration {
	if b {
		return 1
	}
	return 0
}

func (s *StripedTransport) ackPeriod() time.Duration {
	if s.ackEvery > 0 {
		return s.ackEvery
	}
	return ackInterval
}

// SetBatchHint sets the coalescing batch size the Session above this stripe
// should use (see BatchSizeHinter): lanes that take big messages (a Mail.ru
// chat message holds 500 KB) want big batches, and a stripe of them must pass
// that on, or its pieces stay small and the lane windows carry little.
func (s *StripedTransport) SetBatchHint(n int) { s.batchHint = n }

// PreferredBatchBytes implements BatchSizeHinter (0: no preference).
// PreferredBatchBytes returns the carrier's batch target (BatchSizeHinter).
// When FEC is enabled and no explicit hint was set, align batches to 6 full
// FEC pieces (minus AES-GCM/batch framing overhead) so we do not emit a
// half-empty 7th RTP packet on every batch.
func (s *StripedTransport) PreferredBatchBytes() int {
	if s.batchHint > 0 {
		return s.batchHint
	}
	if s.fecOn {
		p := s.snd.piece()
		if aligned := 6*p - 32; aligned > 1024 {
			return aligned
		}
	}
	return 0
}

func (q *sender) cTarget() time.Duration {
	if q.codelTarget > 0 {
		return q.codelTarget
	}
	return codelTarget
}

func (q *sender) cInterval() time.Duration {
	if q.codelInterval > 0 {
		return q.codelInterval
	}
	return codelInterval
}
