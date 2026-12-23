package transport

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/p1neappleXpress/OpenFlux/utils"
)

// Defaults for the coalescing layer. Tunable at runtime via env vars so the
// batch size can be matched to the channel's per-message limits without a
// rebuild (OPENFLUX_BATCH_BYTES / OPENFLUX_BATCH_COUNT / OPENFLUX_BATCH_LINGER_MS).
const (
	defaultMaxBatchBytes = 8192
	defaultMaxBatchCount = 64
	defaultLingerMs      = 5
	batchQueueDepth      = 256 // At most 16 MiB of queued packet data.
	defaultQueueKB       = 512 // queued data waits behind at most this much
	ctrlQueueDepth       = 64  // control frames waiting for the carrier, see TrySend
	defaultFastBytes     = 256 // small packets (SYN/ACK/DNS) bypass bulk HoL on urgent-capable carriers; OPENFLUX_FAST_BYTES=0 disables
	defaultStuckMs       = 3000

	// How much data must be waiting for a small packet to go ahead of it (dataWaits).
	fastBacklogPackets = 2
	fastBacklogBytes   = 32 << 10
	// urgentFrameBytes is the most a small packet's batch holds: one lane packet of the stripe
	// (1250 bytes with its headers), so that it goes out as one piece.
	urgentFrameBytes = 1200

	// strictBatchHint is the largest BatchSizeHinter value that is a hard limit and not a target.
	strictBatchHint = 4096
)

// ErrCarrierStuck is what Send returns for a packet when the queue is full and the carrier has taken
// nothing for stuckAfter: the packet is dropped (the flows above retransmit) instead of holding its sender
// for as long as the carrier stays down.
var ErrCarrierStuck = errors.New("batched transport: the carrier takes nothing")

// ErrQueueFull is what TrySend returns when the control queue has no room.
var ErrQueueFull = errors.New("batched transport: control queue full")

// Backlogged is a transport that tells how many bytes of what it was given
// still wait in it. The batcher asks the carrier below when a small packet
// comes: the data that holds the lanes back may all be down there.
type Backlogged interface {
	Backlog() int
}

// UrgentSender is a transport that takes a frame ahead of the frames it has
// queued. The batcher asks so for a batch that holds a small packet (see
// BatchedTransport.fastBytes): what a person waits for while a download fills
// the lanes. A transport without it treats the frame as any other.
type UrgentSender interface {
	SendUrgent(data []byte) error
}

// BatchedTransport replaces the old per-packet CompressedTransport. It queues
// outgoing tunnel packets, coalesces bursts into a single framed+zstd batch per
// inner transport message, and splits batches back into packets on receive.
//
// This is the symmetric layer: client and exit node must both use it (they do,
// because main.go wraps both the same way).
//
// BatchedTransport speaks wire-format v2 only. Capability negotiation lives
// in NegotiatedTransport (transport/negotiated.go); the retired wire-v3
// prototype is no longer supported and fails startup if forced.
type BatchedTransport struct {
	Transport

	queue chan []byte
	// fast carries the packets no longer than fastBytes (SendOwned) once data
	// waits: they go ahead of the queued data, and a batch that holds one
	// leaves as urgent. queuedLarge counts the packets over fastBytes waiting
	// in queue.
	//
	// fastBytes (OPENFLUX_FAST_BYTES; 1100 marks all but a full segment) is
	// the largest packet that goes ahead of the data already waiting, once a
	// download's worth of data waits (dataWaits). Under a download every batch
	// is full, so at this layer a reply, an ACK, a game or a voice packet would
	// otherwise queue behind megabytes of someone else's segments for as long
	// as the lanes take to carry them. The tunnel carries IP packets: no order
	// is needed between two packets, and TCP puts the segments of one flow
	// right itself.
	//
	// Off by default (0). It needs a queue to go ahead of, and a carrier over
	// an SFU (telemost) keeps none that this can see: what holds a small packet
	// back there is in flight on the lanes and inside the SFU, and the
	// carrier's queue stayed far below fastBacklogBytes through whole live
	// downloads, so nothing ever went ahead. Where the queue is deep - a slow
	// carrier, seconds of data waiting - it has not been run live yet.
	fast        chan []byte
	fastBytes   int
	queuedLarge atomic.Int64
	// ctrl carries control frames (TrySend): they go out ahead of the queued data, and a full ctrl drops
	// the frame, so nothing that sends one can be held by a carrier that takes nothing.
	ctrl chan []byte
	// failingSince is when the carrier started refusing frames (unix nanoseconds), 0 while it takes them.
	// A Send that finds the queue full gives up once this is stuckAfter old.
	failingSince atomic.Int64
	stuckAfter   time.Duration

	// queuedBytes/budget bound the data waiting in queue by size, not only by
	// packet count: with large packets 256 of them is megabytes, which every
	// flow of the tunnel queues behind. space wakes a waiting Send.
	queuedBytes   atomic.Int64
	budget        int64
	space         chan struct{}
	lingerMs      int
	maxBatchBytes int
	maxBatchCount int
	// strictBatch: maxBatchBytes is a hard limit (one datagram of the carrier), see BatchSizeHinter.
	strictBatch bool

	running    atomic.Bool
	lifecycle  sync.Mutex
	stopOnce   sync.Once
	stopCh     chan struct{}
	sendErrors atomic.Uint64
	queueWaits atomic.Uint64
	gate       compressGate // flushLoop only: whether to try zstd on a batch

	// pooled is set when the inner transport is an EncryptedTransport: it seals
	// every frame into a record of its own and keeps nothing of it, so the frame
	// buffer goes back to the pool once it is sent; and the plaintext it hands
	// up is a fresh buffer the batch decoder may alias.
	pooled    bool
	lastFlush time.Time // flushLoop only: when the last batch went out

	mu     sync.RWMutex
	userCb func([]byte)
}

func envInt(name string, def int) int {
	if v := os.Getenv(name); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func envIntNonNeg(name string, def int) int {
	if v := os.Getenv(name); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			return n
		}
	}
	return def
}

// hasUrgentCarrier reports whether the real carrier underneath inner is a
// StripedTransport that supports pieceFast out-of-order urgent delivery.
func hasUrgentCarrier(t Transport) bool {
	for t != nil {
		switch v := t.(type) {
		case *EncryptedTransport:
			t = v.Transport
		case *demuxSide:
			t = v.d.raw
		case *StripedTransport:
			return true
		default:
			return false
		}
	}
	return false
}

// NewBatchedTransport wraps inner with the coalescing layer. An optional
// batchBytesHint (the first variadic value, when > 0) raises the default batch
// size for a carrier whose per-connection limit is on message COUNT, not bytes
// — see BatchSizeHinter. OPENFLUX_BATCH_BYTES still overrides it.
func NewBatchedTransport(inner Transport, batchBytesHint ...int) *BatchedTransport {
	defBatchBytes := defaultMaxBatchBytes
	if len(batchBytesHint) > 0 && batchBytesHint[0] > 0 {
		defBatchBytes = batchBytesHint[0]
	}
	strict := len(batchBytesHint) > 0 && batchBytesHint[0] > 0 && batchBytesHint[0] <= strictBatchHint
	defFast := 0
	if !strict && hasUrgentCarrier(inner) {
		defFast = defaultFastBytes
	}
	_, enc := inner.(*EncryptedTransport)
	b := &BatchedTransport{
		Transport:     inner,
		pooled:        enc,
		queue:         make(chan []byte, batchQueueDepth),
		fast:          make(chan []byte, ctrlQueueDepth),
		fastBytes:     min(envIntNonNeg("OPENFLUX_FAST_BYTES", defFast), 65535),
		ctrl:          make(chan []byte, ctrlQueueDepth),
		stuckAfter:    time.Duration(envInt("OPENFLUX_BATCH_STUCK_MS", defaultStuckMs)) * time.Millisecond,
		lingerMs:      envInt("OPENFLUX_BATCH_LINGER_MS", defaultLingerMs),
		maxBatchBytes: min(envInt("OPENFLUX_BATCH_BYTES", defBatchBytes), maxFrameBytes-65537),
		maxBatchCount: min(envInt("OPENFLUX_BATCH_COUNT", defaultMaxBatchCount), maxFrameRecords-1),
		strictBatch:   strict,
		stopCh:        make(chan struct{}),
		space:         make(chan struct{}, 1),
		budget:        int64(envInt("OPENFLUX_BATCH_QUEUE_KB", defaultQueueKB)) << 10,
	}
	utils.Debugf("[BATCH] created: lingerMs=%d maxBatchBytes=%d maxBatchCount=%d queueCap=%d",
		b.lingerMs, b.maxBatchBytes, b.maxBatchCount, batchQueueDepth)
	return b
}

// SetLinger sets how long a partial batch waits for more frames (ms), unless
// OPENFLUX_BATCH_LINGER_MS overrides it; call before Start.
func (b *BatchedTransport) SetLinger(ms int) {
	if os.Getenv("OPENFLUX_BATCH_LINGER_MS") == "" && ms > 0 {
		b.lingerMs = ms
	}
}

func (b *BatchedTransport) Start() error {
	utils.Debugf("[BATCH] Start() called")
	b.lifecycle.Lock()
	defer b.lifecycle.Unlock()
	if os.Getenv("OPENFLUX_EXPERIMENTAL_WIRE_V3") == "1" {
		return fmt.Errorf("unauthenticated wire-v3 negotiation has been retired; unset OPENFLUX_EXPERIMENTAL_WIRE_V3 and use --negotiate with encryption on both peers")
	}
	select {
	case <-b.stopCh:
		return fmt.Errorf("batched transport is stopped")
	default:
	}
	if b.running.Load() {
		utils.Debugf("[BATCH] Start: already running")
		return nil
	}
	utils.Debugf("[BATCH] Start: starting inner transport")
	if err := b.Transport.Start(); err != nil {
		utils.Debugf("[BATCH] Start: inner Start failed: %v", err)
		return err
	}
	b.running.Store(true)
	go b.flushLoop()
	utils.Debugf("[BATCH] Start: OK")
	return nil
}

func (b *BatchedTransport) Stop() error {
	utils.Debugf("[BATCH] Stop() called")
	b.lifecycle.Lock()
	defer b.lifecycle.Unlock()
	select {
	case <-b.stopCh:
		return nil
	default:
	}
	b.running.Store(false)
	b.stopOnce.Do(func() { close(b.stopCh) })
	return b.Transport.Stop()
}

// Send copies the packet (the caller's buffer may be reused) and enqueues it
// for batching. When the finite queue is full, it waits for capacity so the
// caller applies backpressure instead of losing the packet.
func (b *BatchedTransport) Send(data []byte) error {
	p := make([]byte, len(data))
	copy(p, data)
	return b.SendOwned(p)
}

// SendOwned is Send for a caller that hands the buffer over: it is queued as
// it is and must not be touched afterwards.
func (b *BatchedTransport) SendOwned(p []byte) error {
	if !b.running.Load() {
		if utils.DebugEnabled() {
			utils.Debugf("[BATCH] Send: not running, dropping %d bytes", len(p))
		}
		return fmt.Errorf("batched transport is not running")
	}
	if len(p) > 65535 {
		if utils.DebugEnabled() {
			utils.Debugf("[BATCH] Send: packet too large %d", len(p))
		}
		return fmt.Errorf("packet too large for batch record: %d bytes", len(p))
	}
	if err := b.reserve(int64(len(p))); err != nil {
		return err
	}
	q, large := b.queue, len(p) > b.fastBytes
	if !large && b.dataWaits() {
		q = b.fast
	}
	if large {
		b.queuedLarge.Add(1)
	}
	select {
	case <-b.stopCh:
		b.queuedBytes.Add(-int64(len(p)))
		if large {
			b.queuedLarge.Add(-1)
		}
		return fmt.Errorf("batched transport is stopped")
	case q <- p:
	default:
		b.queueWaits.Add(1)
		if err := b.waitForQueue(p, q); err != nil {
			b.queuedBytes.Add(-int64(len(p)))
			if large {
				b.queuedLarge.Add(-1)
			}
			return err
		}
	}
	if !b.running.Load() {
		return fmt.Errorf("batched transport is stopped")
	}
	if utils.DebugEnabled() {
		utils.Debugf("[BATCH] Send: enqueued %d bytes (queue %d/%d, fast %d/%d)",
			len(p), len(b.queue), cap(b.queue), len(b.fast), cap(b.fast))
	}
	return nil
}

// TrySend queues a control frame (hello, ping, challenge) ahead of the data and never waits: when the
// carrier takes nothing and the small control queue is full the frame is dropped, which the periodic
// senders of these frames make up for. Send would hold its caller until the carrier took the backlog,
// and a carrier that never does (a Direct listener nobody dials) held the Session's keepalive loop and
// its receive path for good.
func (b *BatchedTransport) TrySend(data []byte) error {
	if !b.running.Load() {
		return fmt.Errorf("batched transport is not running")
	}
	if len(data) > 65535 {
		return fmt.Errorf("packet too large for batch record: %d bytes", len(data))
	}
	p := make([]byte, len(data))
	copy(p, data)
	select {
	case b.ctrl <- p:
		return nil
	default:
		return ErrQueueFull
	}
}

// stuckFor is how long the carrier has been refusing frames, 0 while it takes them.
func (b *BatchedTransport) stuckFor() time.Duration {
	since := b.failingSince.Load()
	if since == 0 {
		return 0
	}
	return time.Since(time.Unix(0, since))
}

// stuck reports that the carrier has refused frames for stuckAfter: a Send that would have to wait gives up.
func (b *BatchedTransport) stuck() bool {
	return b.stuckAfter > 0 && b.stuckFor() >= b.stuckAfter
}

func (b *BatchedTransport) noteStuck() {
	if utils.Throttled(fmt.Sprintf("batch.stuck.%p", b), time.Minute) {
		utils.Infof("[BATCH] the carrier has taken nothing for %v: packets for it are dropped until it does (%d queued)",
			b.stuckFor().Round(time.Second), len(b.queue))
	}
}

// dataWaits reports whether a download's worth of data waits to be carried:
// large packets in the queue, or what the carrier below still holds. A large
// packet or two among small ones is not one, and those keep their turn.
func (b *BatchedTransport) dataWaits() bool {
	if b.queuedLarge.Load() >= fastBacklogPackets {
		return true
	}
	if w, ok := b.Transport.(Backlogged); ok {
		return w.Backlog() >= fastBacklogBytes
	}
	return false
}

// waitForQueue queues p once the queue has room. A flow feels backpressure while the carrier is slow or
// reconnecting, but is not held by one that has taken nothing for stuckAfter: then p is dropped, and so is
// every later packet at once until the carrier takes a frame again.
func (b *BatchedTransport) waitForQueue(p []byte, q chan []byte) error {
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		if b.stuck() {
			b.noteStuck()
			return ErrCarrierStuck
		}
		select {
		case <-b.stopCh:
			return fmt.Errorf("batched transport is stopped")
		case q <- p:
			return nil
		case <-tick.C:
		}
	}
}

// reserve waits until size more bytes fit the queue budget (an empty queue
// always takes one packet), counting them as queued. It fails when the
// transport stops meanwhile, or when the carrier has taken nothing for
// stuckAfter. The wait is what makes a flow feel backpressure.
func (b *BatchedTransport) reserve(size int64) error {
	if b.budget <= 0 {
		return nil
	}
	waited := false
	for {
		cur := b.queuedBytes.Load()
		if cur == 0 || cur+size <= b.budget {
			if b.queuedBytes.CompareAndSwap(cur, cur+size) {
				return nil
			}
			continue
		}
		if b.stuck() {
			b.noteStuck()
			return ErrCarrierStuck
		}
		if !waited {
			waited = true
			b.queueWaits.Add(1)
		}
		select {
		case <-b.space:
		case <-b.stopCh:
			return fmt.Errorf("batched transport is stopped")
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// took accounts for a packet leaving the queue.
func (b *BatchedTransport) took(p []byte) {
	b.queuedBytes.Add(-int64(len(p)))
	if len(p) > b.fastBytes {
		b.queuedLarge.Add(-1)
	}
	select {
	case b.space <- struct{}{}:
	default:
	}
}

func (b *BatchedTransport) Stats() TransportStats {
	stats := b.Transport.Stats()
	stats.QueueWaits += b.queueWaits.Load()
	stats.SendRetries += b.sendErrors.Load()
	return stats
}

func (b *BatchedTransport) Receive(callback func([]byte)) {
	utils.Debugf("[BATCH] Receive: callback installed")
	b.mu.Lock()
	b.userCb = callback
	b.mu.Unlock()

	// Frames here are plaintext and can carry control messages with cookie
	// jars, so their hexdumps need --sensitive as well as -ddd.
	b.Transport.Receive(func(data []byte) {
		if utils.DebugEnabled() {
			utils.Debugf("[BATCH] Recv: %d wire bytes", len(data))
		}
		if utils.IsVerbose() && utils.Sensitive() {
			utils.Debugf("[BATCH] Recv wire hexdump:\n%s", hex.Dump(data))
		}
		pkts, err := decodeBatchOpt(data, b.pooled)
		if err != nil {
			utils.Debugf("[BATCH] decode error (%d bytes): %v", len(data), err)
			hintCodecMismatch(data, false)
			if utils.IsVerbose() && utils.Sensitive() {
				utils.Debugf("[BATCH] bad frame hexdump:\n%s", hex.Dump(data))
			}
			return
		}
		if utils.DebugEnabled() {
			utils.Debugf("[BATCH] Recv: decoded %d packets", len(pkts))
		}
		b.mu.RLock()
		cb := b.userCb
		b.mu.RUnlock()
		if cb == nil {
			utils.Debugf("[BATCH] Recv: no callback, dropping %d packets", len(pkts))
			return
		}
		for i, p := range pkts {
			if utils.DebugEnabled() {
				utils.Debugf("[BATCH] Recv: delivering packet %d/%d size=%d", i+1, len(pkts), len(p))
			}
			if utils.IsVerbose() && utils.Sensitive() {
				utils.Debugf("[BATCH] packet %d hexdump:\n%s", i+1, hex.Dump(p))
			}
			cb(p)
		}
	})
}

// SendErrors counts Transport.Send failures observed by the batching layer.
func (b *BatchedTransport) SendErrors() uint64 { return b.sendErrors.Load() }

// batchKinds are what a packet of a batch came from (next): a control frame or
// a small packet makes the batch urgent, the rest does not.
const (
	batchData = iota
	batchFast
	batchCtrl
)

// next takes what waits for the batch being built, in its order: control
// frames, then small packets, then the data. ok is false when nothing waits;
// withData false leaves the data where it is.
func (b *BatchedTransport) next(withData bool) (p []byte, kind int, ok bool) {
	select {
	case p = <-b.ctrl:
		return p, batchCtrl, true
	default:
	}
	select {
	case p = <-b.fast:
		b.took(p)
		return p, batchFast, true
	default:
	}
	if !withData {
		return nil, batchData, false
	}
	select {
	case p = <-b.queue:
		b.took(p)
		return p, batchData, true
	default:
	}
	return nil, batchData, false
}

// put hands a batch to the carrier; an urgent one ahead of what the carrier
// has queued (UrgentSender).
func (b *BatchedTransport) put(encoded []byte, kind int) error {
	if kind != batchData {
		if u, ok := b.Transport.(UrgentSender); ok {
			return u.SendUrgent(encoded)
		}
	}
	return b.Transport.Send(encoded)
}

func (b *BatchedTransport) recordSendError(err error) {
	b.sendErrors.Add(1)
	utils.Debugf("[BATCH] send error (total=%d): %v", b.sendErrors.Load(), err)
}

// retryWait is the pause before the pending batch is offered to the carrier again, given how long the
// carrier has been refusing: a hiccup is retried at once, a carrier that stays down every half second.
func retryWait(failing time.Duration) time.Duration {
	switch {
	case failing < time.Second:
		return 10 * time.Millisecond
	case failing < 5*time.Second:
		return 100 * time.Millisecond
	default:
		return 500 * time.Millisecond
	}
}

func (b *BatchedTransport) flushLoop() {
	utils.Debugf("[BATCH] flushLoop: started")
	var carry []byte // a packet that did not fit the strict batch being built: it starts the next one
	var carryKind int
	for b.running.Load() {
		var first []byte
		kind := batchData // what the batch holds at its most urgent
		if carry != nil {
			first, kind, carry, carryKind = carry, carryKind, nil, batchData
		} else {
			if p, k, ok := b.next(true); ok {
				first, kind = p, k
			} else {
				select {
				case <-b.stopCh:
					utils.Debugf("[BATCH] flushLoop: stop signal, exiting")
					return
				case p := <-b.ctrl:
					first, kind = p, batchCtrl
				case p := <-b.fast:
					b.took(p)
					first, kind = p, batchFast
				case p := <-b.queue:
					b.took(p)
					first, kind = p, batchData
				}
			}
			if utils.DebugEnabled() {
				utils.Debugf("[BATCH] flushLoop: dequeued first packet size=%d (queue %d/%d, fast %d/%d)",
					len(first), len(b.queue), cap(b.queue), len(b.fast), cap(b.fast))
			}
		}
		batch := [][]byte{first}
		size := 2 + len(first)
		// A small packet's batch takes no data with it and is gone at once: it
		// stays one lane packet for the stripe, which sends it ahead of what it
		// holds, hands it up at the far end without waiting for a hole, and
		// carries it on every lane while they lose (see StripedTransport).
		lone := kind == batchFast

		// Phase 1: absorb everything already queued (burst coalescing). This
		// alone collapses a window's worth of segments into one message.
	drainNow:
		for size < b.maxBatchBytes && len(batch) < b.maxBatchCount {
			p, k, ok := b.next(!lone)
			if !ok {
				break drainNow
			}
			if (b.strictBatch && size+2+len(p) > b.maxBatchBytes) || (lone && size+2+len(p) > urgentFrameBytes) {
				carry, carryKind = p, k
				break drainNow
			}
			kind = max(kind, k)
			batch = append(batch, p)
			size += 2 + len(p)
		}
		if utils.DebugEnabled() {
			utils.Debugf("[BATCH] flushLoop: phase1 drained to %d packets, %d bytes", len(batch), size)
		}

		// Phase 2: brief linger to catch stragglers arriving just after the
		// burst. Negligible next to the channel RTT, but it fills batches
		// during steady bulk transfer.
		// Nothing else was waiting and the carrier has been quiet: a lone packet
		// after a pause (a SYN, a request, an ACK) goes out at once. Lingering
		// only pays while packets keep coming. Done for carriers whose messages
		// are cheap; one that is rate limited in messages keeps coalescing.
		idle := b.gate.cheapBytes && len(batch) == 1 &&
			time.Since(b.lastFlush) > time.Duration(b.lingerMs)*time.Millisecond
		if !lone && !idle && carry == nil && b.lingerMs > 0 && size < b.maxBatchBytes && len(batch) < b.maxBatchCount {
			timer := time.NewTimer(time.Duration(b.lingerMs) * time.Millisecond)
		linger:
			for size < b.maxBatchBytes && len(batch) < b.maxBatchCount {
				p, k, ok := b.next(true)
				if ok {
					kind = max(kind, k)
					if b.strictBatch && size+2+len(p) > b.maxBatchBytes {
						carry, carryKind = p, k
						break linger
					}
					batch = append(batch, p)
					size += 2 + len(p)
					continue
				}
				select {
				case <-b.stopCh:
					timer.Stop()
					utils.Debugf("[BATCH] flushLoop: stop during linger, exiting")
					return
				case p = <-b.ctrl:
					k = batchCtrl
				case p = <-b.fast:
					b.took(p)
					k = batchFast
				case p = <-b.queue:
					b.took(p)
					k = batchData
				case <-timer.C:
					break linger
				}
				if b.strictBatch && size+2+len(p) > b.maxBatchBytes {
					carry, carryKind = p, k
					break linger
				}
				kind = max(kind, k)
				batch = append(batch, p)
				size += 2 + len(p)
			}
			timer.Stop()
			if utils.DebugEnabled() {
				utils.Debugf("[BATCH] flushLoop: phase2 linger done, %d packets, %d bytes",
					len(batch), size)
			}
		}

		encoded := encodeBatchGated(batch, &b.gate)
		b.lastFlush = time.Now()
		// The packets were handed over with SendOwned (or copied by Send): their
		// bytes are in the frame now.
		for i, p := range batch {
			putBuf(p)
			batch[i] = nil
		}
		if utils.DebugEnabled() {
			utils.Debugf("[BATCH] flushLoop: sending batch of %d packets (%d raw -> %d wire bytes)",
				len(batch), size, len(encoded))
		}
		if utils.IsVerbose() && utils.Sensitive() {
			utils.Debugf("[BATCH] flushLoop: batch hexdump:\n%s", hex.Dump(encoded))
		}
		for b.running.Load() {
			if err := b.put(encoded, kind); err == nil {
				b.failingSince.Store(0)
				if utils.DebugEnabled() {
					utils.Debugf("[BATCH] flushLoop: batch sent OK")
				}
				if b.pooled {
					putBuf(encoded)
				}
				break
			} else if errors.Is(err, ErrRecordTooLarge) {
				// No retry will ever fit it: drop the frame (the flows above resend).
				b.recordSendError(err)
				utils.Infof("[BATCH] a frame of %d bytes cannot be carried and is dropped: %v", len(encoded), err)
				break
			} else {
				b.recordSendError(err)
				b.failingSince.CompareAndSwap(0, time.Now().UnixNano())
			}
			// Keep this batch ahead of later ones while the carrier is full or
			// reconnecting. A finite wait avoids spinning on a nonblocking Send;
			// a carrier that stays down is asked less and less often.
			timer := time.NewTimer(retryWait(b.stuckFor()))
			select {
			case <-b.stopCh:
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}
	utils.Debugf("[BATCH] flushLoop: exit (running=false)")
}
