package transport

import (
	"encoding/binary"
	"math"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/p1neappleXpress/OpenFlux/utils"
)

// Forward error correction for lanes that lose. An SFU drops a tenth to a
// half of what a lane sends, in bursts, and the stripe delivers in order: a
// lost piece holds back every piece behind it until the sender has sent it
// again - a round trip at least, and seconds when the resend is lost too
// (measured 09.12.2026: a download at 12 Mbit/s and, over the same tunnel, a
// request every 120 ms; a tenth of the requests took over 800 ms). So the
// sender adds parity to what it sends, and the receiver makes a lost piece
// out of what did arrive, without a round trip.
//
// Every fecPieces new pieces make one group - fewer when traffic is light
// and the group has waited fecFlush. The parity of a group is Reed-Solomon
// over GF(256) in systematic Cauchy form: any one parity piece repairs any
// one lost piece of its group, so as many losses are repaired as parity
// pieces arrived, wherever in the group they fell. How much parity a group
// gets follows what the lanes lost in the last second, more while they lose
// more; a group of one piece gets one, a second copy.
//
//	parity [0xA9][base u32][low u32][k u8][j u8][len u16 * k][vector]
//
// is parity piece j of the group whose pieces are the seqs base..base+k-1.
// The vector is as long as the longest of them, each zero-padded to that.
// A receiver that knows no parity hands it up as lane filler and is none
// the worse, and the sender sends none until an ack says the receiver makes
// pieces out of it (the ack's trailer, see ackFrame).

const (
	stripeParityMagic = 0xA9
	stripeFecAckMagic = 0x5A // the ack's trailer
	fecAckParity      = 1    // trailer flag: this receiver makes pieces out of parity
	parityHeader      = 11   // magic, base, low, k, j

	fecPieces     = 16                    // pieces in a full group
	fecMaxParity  = fecPieces             // the most parity a group gets
	fecKeep       = 16 * fecPieces        // pieces the receiver keeps to work parity out with
	fecGrace      = 3 * time.Millisecond  // how long parity that overtook its group's pieces waits for them
	fecGroupsMax  = 256                   // groups waiting for enough parity
	fecGroupAge   = 2 * time.Second       // ...or this long
	fecFlush      = 20 * time.Millisecond // how long a group waits for more pieces
	fecSteer      = 6 * time.Millisecond  // how long parity waits for a lane other than its group's
	fecPieceBytes = 1250                  // a piece with parity: room in a lane packet for the lengths
	fecQueueMax   = 8 * fecPieces         // parity pieces waiting for a lane
)

// fecEnv: STRIPE_FEC=0 turns parity off, on both sides.
var fecEnv = os.Getenv("STRIPE_FEC") != "0"

// fecFits says whether parity is made for pieces of piece bytes (0: the
// default size): for pieces of one small lane packet, which are then kept
// to fecPieceBytes to leave the packet room for the lengths. A carrier of
// big messages has none - it declares NoFEC - and gets none by default
// either: its pieces are not cut down for it.
func fecFits(piece int) bool {
	if piece == 0 {
		piece = stripePieceBytes
	}
	return piece <= 2*fecPieceBytes
}

// GF(256) with the polynomial x^8+x^4+x^3+x^2+1: tables of the powers of 2
// plus a 64 KiB full multiplication table (each multiplier's 256-byte row
// fits in L1 cache, turning per-byte GF multiply-XOR into a single branchless
// lookup).
var (
	gfExp      [512]byte
	gfLog      [256]byte
	gfMulTable [256][256]byte
)

func init() {
	x := 1
	for i := 0; i < 255; i++ {
		gfExp[i], gfLog[x] = byte(x), byte(i)
		x <<= 1
		if x&0x100 != 0 {
			x ^= 0x11d
		}
	}
	for i := 255; i < 512; i++ {
		gfExp[i] = gfExp[i-255]
	}
	for c := 1; c < 256; c++ {
		lc := int(gfLog[c])
		for b := 1; b < 256; b++ {
			gfMulTable[c][b] = gfExp[lc+int(gfLog[b])]
		}
	}
}

func gfMul(a, b byte) byte { return gfMulTable[a][b] }

func gfInv(a byte) byte { return gfExp[255-int(gfLog[a])] }

// fecCoef is the share of piece i in parity piece j: a Cauchy matrix over
// GF(256), every square part of which is invertible.
func fecCoef(j, i int) byte { return gfInv(byte(j) ^ byte(fecMaxParity+i)) }

// fecMulXor adds c times src to dst using the branchless L1 multiplication
// table with 8x unrolling.
func fecMulXor(dst, src []byte, c byte) {
	n := len(src)
	if n == 0 || c == 0 {
		return
	}
	dst = dst[:n]
	if c == 1 {
		i := 0
		for ; i+7 < n; i += 8 {
			dst[i] ^= src[i]
			dst[i+1] ^= src[i+1]
			dst[i+2] ^= src[i+2]
			dst[i+3] ^= src[i+3]
			dst[i+4] ^= src[i+4]
			dst[i+5] ^= src[i+5]
			dst[i+6] ^= src[i+6]
			dst[i+7] ^= src[i+7]
		}
		for ; i < n; i++ {
			dst[i] ^= src[i]
		}
		return
	}
	tbl := &gfMulTable[c]
	i := 0
	for ; i+7 < n; i += 8 {
		dst[i] ^= tbl[src[i]]
		dst[i+1] ^= tbl[src[i+1]]
		dst[i+2] ^= tbl[src[i+2]]
		dst[i+3] ^= tbl[src[i+3]]
		dst[i+4] ^= tbl[src[i+4]]
		dst[i+5] ^= tbl[src[i+5]]
		dst[i+6] ^= tbl[src[i+6]]
		dst[i+7] ^= tbl[src[i+7]]
	}
	for ; i < n; i++ {
		dst[i] ^= tbl[src[i]]
	}
}

// fecScale multiplies dst by c using the branchless L1 multiplication table.
func fecScale(dst []byte, c byte) {
	n := len(dst)
	if n == 0 || c == 1 {
		return
	}
	if c == 0 {
		clear(dst)
		return
	}
	tbl := &gfMulTable[c]
	i := 0
	for ; i+7 < n; i += 8 {
		dst[i] = tbl[dst[i]]
		dst[i+1] = tbl[dst[i+1]]
		dst[i+2] = tbl[dst[i+2]]
		dst[i+3] = tbl[dst[i+3]]
		dst[i+4] = tbl[dst[i+4]]
		dst[i+5] = tbl[dst[i+5]]
		dst[i+6] = tbl[dst[i+6]]
		dst[i+7] = tbl[dst[i+7]]
	}
	for ; i < n; i++ {
		dst[i] = tbl[dst[i]]
	}
}

// fecParity makes parity piece j of a group: the pieces, each as long as it
// is, zero up to len(dst).
func fecParity(dst []byte, pieces [][]byte, j int) {
	for i, p := range pieces {
		fecMulXor(dst, p, fecCoef(j, i))
	}
}

// fecRepair makes the missing pieces of a group out of the rest and its
// parity. have is the group's pieces by index, nil for a missing one; par
// the parity pieces that arrived, by number. What comes back has the made
// pieces where have is nil and nil elsewhere; nil when too little arrived to
// make them out.
func fecRepair(have [][]byte, lens []int, par map[int][]byte) [][]byte {
	var missing []int
	for i, p := range have {
		if p == nil {
			missing = append(missing, i)
		}
	}
	if len(missing) == 0 || len(par) < len(missing) {
		return nil
	}
	rows := make([]int, 0, len(missing))
	for j := range par {
		rows = append(rows, j)
	}
	sort.Ints(rows)
	rows = rows[:len(missing)]
	m := len(missing)
	// Row a is parity rows[a]'s equation with what arrived taken to its
	// right side: the unknown pieces' coefficients, and the vector.
	coef := make([][]byte, m)
	rhs := make([][]byte, m)
	for a, j := range rows {
		r := append([]byte(nil), par[j]...)
		for i, p := range have {
			fecMulXor(r, p, fecCoef(j, i))
		}
		row := make([]byte, m)
		for b, mi := range missing {
			row[b] = fecCoef(j, mi)
		}
		coef[a], rhs[a] = row, r
	}
	for c := 0; c < m; c++ {
		p := c
		for p < m && coef[p][c] == 0 {
			p++
		}
		if p == m {
			return nil
		}
		coef[c], coef[p], rhs[c], rhs[p] = coef[p], coef[c], rhs[p], rhs[c]
		if inv := gfInv(coef[c][c]); inv != 1 {
			for b := c; b < m; b++ {
				coef[c][b] = gfMul(coef[c][b], inv)
			}
			fecScale(rhs[c], inv)
		}
		for r := 0; r < m; r++ {
			if f := coef[r][c]; r != c && f != 0 {
				for b := c; b < m; b++ {
					coef[r][b] ^= gfMul(f, coef[c][b])
				}
				fecMulXor(rhs[r], rhs[c], f)
			}
		}
	}
	out := make([][]byte, len(have))
	for b, mi := range missing {
		out[mi] = rhs[b][:lens[mi]]
	}
	return out
}

// ---- the sender ----

// parityFrame is parity waiting for a lane.
type parityFrame struct {
	b    []byte
	lane int // the lane its group's last piece left on
	hint int // the lane it is steered to
	at   time.Time
}

// fecGroup is the sender's group being made (the sender's mutex held).
type fecGroup struct {
	pieces [][]byte // [flag][payload], as they go out
	lens   []uint16
	base   uint32 // seq of its first piece
	low    uint32
	lane   int       // lane of its last piece
	at     time.Time // when its first piece left
}

// fecAdd puts a new piece in the open group, and closes the group once it
// is full.
func (q *sender) fecAdd(buf []byte, lane int, now time.Time) {
	g := &q.fec
	if len(g.pieces) == 0 {
		g.base, g.low, g.at = q.seq, q.low, now
	}
	p := buf[stripeHeader:]
	g.pieces = append(g.pieces, append([]byte(nil), p...))
	g.lens = append(g.lens, uint16(len(p)))
	g.lane = lane
	if len(g.pieces) >= fecPieces {
		q.fecClose(now)
	}
}

// fecFlush closes the open group if it has waited long enough for more.
func (q *sender) fecFlush(now time.Time) {
	if g := &q.fec; len(g.pieces) > 0 && now.Sub(g.at) >= fecFlush {
		q.fecClose(now)
	}
}

// fecClose finishes the open group: its parity pieces wait for the lanes.
func (q *sender) fecClose(now time.Time) {
	g := &q.fec
	if len(g.pieces) == 0 {
		return
	}
	k, n := len(g.pieces), 0
	for _, l := range g.lens {
		n = max(n, int(l))
	}
	par, lanes := q.fecParityCount(now), q.fecLanes()
	for j := 0; j < par; j++ {
		b := make([]byte, parityHeader+2*k+n)
		b[0] = stripeParityMagic
		binary.BigEndian.PutUint32(b[1:5], g.base)
		binary.BigEndian.PutUint32(b[5:9], g.low)
		b[9], b[10] = byte(k), byte(j)
		for i, l := range g.lens {
			binary.BigEndian.PutUint16(b[parityHeader+2*i:], l)
		}
		fecParity(b[parityHeader+2*k:], g.pieces, j)
		q.fecQ = append(q.fecQ, parityFrame{b: b, lane: g.lane, hint: (g.lane + 1 + j) % lanes, at: now})
		q.fecMade++
	}
	g.pieces, g.lens = g.pieces[:0], g.lens[:0]
	if over := len(q.fecQ) - fecQueueMax; over > 0 {
		// No lane has taken parity for a while: the oldest groups are past
		// mending anyway.
		q.fecQ = append([]parityFrame(nil), q.fecQ[over:]...)
		if utils.Throttled("stripe.fec.queue", time.Second) {
			utils.Debugf("[STRIPE] %d parity pieces waiting for a lane: dropped the oldest %d", len(q.fecQ), over)
		}
	}
}

// fecParityCount is how much parity a group of k pieces gets: what the lanes
// lost in the last second and half as much again, and one piece at least.
func (q *sender) fecParityCount(now time.Time) int {
	loss, lanes := 0.0, 0
	for i := range q.lane {
		if l := &q.lane[i]; l.started && now.Sub(l.lossAt) < 2*time.Second {
			loss += l.loss
			lanes++
		}
	}
	k := len(q.fec.pieces)
	if lanes > 0 {
		loss /= float64(lanes)
	}
	m := math.Round(float64(k) * (1.5*loss + 0.05))
	return min(max(int(m), 1), min(k, fecMaxParity))
}

// fecLanes is how many lanes have carried anything.
func (q *sender) fecLanes() int {
	n := 0
	for i := range q.lane {
		if q.lane[i].started {
			n++
		}
	}
	return max(n, 1)
}

// fecTake hands lane i up to room parity pieces: those steered to it first.
// A piece goes to any lane but its group's after a millisecond, and to that
// lane too once it has waited fecSteer - losses come in bursts on a lane,
// and parity is worth most where the loss was not.
func (q *sender) fecTake(i, room int, now time.Time, out [][]byte) ([][]byte, int) {
	n := 0
	for len(out) < room && len(q.fecQ) > 0 {
		pick := -1
		for x, f := range q.fecQ {
			waited := now.Sub(f.at)
			if f.hint == i || (f.lane != i && waited >= time.Millisecond) || waited >= fecSteer {
				pick = x
				break
			}
		}
		if pick < 0 {
			break
		}
		out = append(out, q.fecQ[pick].b)
		q.fecQ = append(q.fecQ[:pick], q.fecQ[pick+1:]...)
		n++
	}
	return out, n
}

// ---- the receiver ----

// fecDecoder is the receiver's half: the last pieces, to work parity out
// with, and the parity that came for groups still short of pieces.
type fecDecoder struct {
	mu     sync.Mutex
	keep   []fecKept
	groups map[uint32]*fecShort
	newest uint32 // the last seq kept
	kept   bool
	n      int // pieces made out
}

// fecKept is one of the last fecKeep pieces, by seq.
type fecKept struct {
	seq  uint32
	data []byte
}

// fecShort is a group's parity that came while pieces of the group were
// still missing.
type fecShort struct {
	low  uint32
	lens []uint16
	par  map[int][]byte
	at   time.Time // when its first parity came
}

func newFECDecoder() *fecDecoder {
	return &fecDecoder{keep: make([]fecKept, fecKeep), groups: make(map[uint32]*fecShort)}
}

// keepPiece remembers a piece that arrived, for the parity of its group, and
// mends what its arrival lets (parity that had overtaken the group's pieces).
func (d *fecDecoder) keepPiece(seq uint32, data []byte, put func(seq, low uint32, piece []byte)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := &d.keep[seq%fecKeep]
	k.seq, k.data = seq, append(k.data[:0], data...)
	if !d.kept || seqBefore(d.newest, seq) {
		d.newest = seq
	}
	d.kept = true
	if len(d.groups) > 0 {
		d.mendLocked(put, time.Now())
	}
}

// takeParity takes a parity piece and mends what its group's parity now
// makes out (mendLocked).
func (d *fecDecoder) takeParity(b []byte, put func(seq, low uint32, piece []byte)) {
	if len(b) < parityHeader+2 || b[9] == 0 || b[10] >= b[9] {
		return
	}
	k, j := int(b[9]), int(b[10])
	if len(b) < parityHeader+2*k {
		return
	}
	lens, n := make([]uint16, k), 0
	for i := range lens {
		lens[i] = binary.BigEndian.Uint16(b[parityHeader+2*i:])
		n = max(n, int(lens[i]))
	}
	if len(b) != parityHeader+2*k+n {
		return
	}
	base := binary.BigEndian.Uint32(b[1:5])
	d.mu.Lock()
	defer d.mu.Unlock()
	g := d.groups[base]
	if g == nil {
		if d.kept && d.newest-base >= fecKeep {
			return // its pieces are gone from the keep: nothing to mend them with
		}
		g = &fecShort{low: binary.BigEndian.Uint32(b[5:9]), lens: lens, par: map[int][]byte{}, at: time.Now()}
		if len(d.groups) >= fecGroupsMax {
			d.forgetLocked(time.Now().Add(-fecGroupAge), true)
		}
		d.groups[base] = g
	}
	if len(g.lens) != k {
		return // not the group this base was first named with
	}
	g.par[j] = append([]byte(nil), b[parityHeader+2*k:]...)
	d.mendLocked(put, time.Now())
}

// tick mends what waiting has let (parity that overtook its group's last
// piece), and forgets the groups nobody could mend any more.
func (d *fecDecoder) tick(put func(seq, low uint32, piece []byte), now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.groups) == 0 {
		return
	}
	d.mendLocked(put, now)
	d.forgetLocked(now.Add(-fecGroupAge), false)
}

// mendLocked makes the missing pieces of every group out for which enough
// parity has arrived (the decoder's mutex held).
func (d *fecDecoder) mendLocked(put func(seq, low uint32, piece []byte), now time.Time) {
	for base, g := range d.groups {
		k := len(g.lens)
		if d.kept && d.newest-base >= fecKeep {
			delete(d.groups, base) // its pieces have left the keep
			continue
		}
		if d.kept && seqBefore(d.newest, base+uint32(k)-1) && now.Sub(g.at) < fecGrace {
			continue // parity overtook the group's last piece: it may still be coming
		}
		have := make([][]byte, k)
		for i := range have {
			if kp := &d.keep[(base+uint32(i))%fecKeep]; kp.seq == base+uint32(i) && len(kp.data) == int(g.lens[i]) {
				have[i] = kp.data
			}
		}
		missing := 0
		for _, p := range have {
			if p == nil {
				missing++
			}
		}
		if missing == 0 {
			delete(d.groups, base) // nothing left to mend
			continue
		}
		if len(g.par) < missing {
			continue
		}
		made := fecRepair(have, fecLens(g.lens), g.par)
		if made == nil {
			continue
		}
		delete(d.groups, base)
		for i, p := range made {
			if p != nil {
				// Kept as if it had arrived, so that a later parity piece of
				// the group does not make it out a second time.
				seq := base + uint32(i)
				kp := &d.keep[seq%fecKeep]
				kp.seq, kp.data = seq, append(kp.data[:0], p...)
				put(seq, g.low, p)
				d.n++
			}
		}
	}
}

func fecLens(lens []uint16) []int {
	out := make([]int, len(lens))
	for i, l := range lens {
		out[i] = int(l)
	}
	return out
}

func (d *fecDecoder) forgetLocked(cutoff time.Time, force bool) {
	for base, g := range d.groups {
		if force || g.at.Before(cutoff) {
			delete(d.groups, base)
		}
	}
}

// made is how many pieces parity has made out so far.
func (d *fecDecoder) made() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.n
}

// fecKnownPeer is for the stats: whether an ack said the receiver makes
// pieces out of parity.
func (q *sender) fecKnownPeer() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.fecPeer
}
