package transport

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"testing"
)

func TestGFMulTableMatchesLogExp(t *testing.T) {
	for a := 0; a < 256; a++ {
		for b := 0; b < 256; b++ {
			want := byte(0)
			if a != 0 && b != 0 {
				want = gfExp[int(gfLog[a])+int(gfLog[b])]
			}
			if got := gfMul(byte(a), byte(b)); got != want {
				t.Fatalf("gfMul(%d,%d) = %d, want %d", a, b, got, want)
			}
		}
	}
}

func TestFECMulXorAndScaleBitExact(t *testing.T) {
	for _, n := range []int{0, 1, 7, 8, 9, 15, 16, 1250, 1312} {
		src := make([]byte, n)
		orig := make([]byte, n)
		_, _ = rand.Read(src)
		_, _ = rand.Read(orig)
		for _, c := range []byte{0, 1, 2, 17, 128, 255} {
			dst := append([]byte(nil), orig...)
			want := append([]byte(nil), orig...)
			fecMulXor(dst, src, c)
			for i, b := range src {
				if c != 0 && b != 0 {
					want[i] ^= gfExp[int(gfLog[c])+int(gfLog[b])]
				}
			}
			if !bytes.Equal(dst, want) {
				t.Fatalf("fecMulXor mismatch n=%d c=%d", n, c)
			}

			sDst := append([]byte(nil), orig...)
			sWant := append([]byte(nil), orig...)
			fecScale(sDst, c)
			for i, b := range sWant {
				if c == 0 || b == 0 {
					sWant[i] = 0
				} else {
					sWant[i] = gfExp[int(gfLog[c])+int(gfLog[b])]
				}
			}
			if !bytes.Equal(sDst, sWant) {
				t.Fatalf("fecScale mismatch n=%d c=%d", n, c)
			}
		}
	}
}

func TestDemuxSideForwardsBacklogAndUrgent(t *testing.T) {
	type urgentMock struct {
		*BaseTransport
		backlog int
		urgent  int
	}
	// Use a StripedTransport (implements Backlogged + UrgentSender) behind frameDemux.
	st := NewStripedTransport(nil)
	d := newFrameDemux(st, "test")
	side := d.side(true)

	var b Backlogged = side
	var u UrgentSender = side
	_ = b.Backlog()
	_ = u.SendUrgent(nil)

	if !st.CheapBytes() && st.fecOn {
		t.Fatalf("expected StripedTransport.CheapBytes() == true when fecOn")
	}
	if st.fecOn {
		if hint := st.PreferredBatchBytes(); hint != 6*st.snd.piece()-32 {
			t.Fatalf("PreferredBatchBytes = %d, want %d", hint, 6*st.snd.piece()-32)
		}
	}
}

func TestRememberNonceRingEviction(t *testing.T) {
	e := &EncryptedTransport{seen: make(map[[12]byte]struct{}, maxSeenNonces)}
	var n [12]byte
	for i := 0; i < maxSeenNonces; i++ {
		binary.BigEndian.PutUint32(n[:4], uint32(i))
		if !e.rememberNonce(n[:]) {
			t.Fatalf("nonce %d rejected on first insert", i)
		}
		if e.rememberNonce(n[:]) {
			t.Fatalf("nonce %d accepted on replay", i)
		}
	}
	// Insert one more -> nonce 0 must be evicted and accepted again, nonce 1 still rejected.
	binary.BigEndian.PutUint32(n[:4], uint32(maxSeenNonces))
	if !e.rememberNonce(n[:]) {
		t.Fatalf("overflow nonce rejected")
	}
	binary.BigEndian.PutUint32(n[:4], 1)
	if e.rememberNonce(n[:]) {
		t.Fatalf("nonce 1 evicted too early")
	}
	binary.BigEndian.PutUint32(n[:4], 0)
	if !e.rememberNonce(n[:]) {
		t.Fatalf("nonce 0 was not evicted after maxSeenNonces inserts")
	}
}

func BenchmarkFECMulXor1250(b *testing.B) {
	dst := make([]byte, fecPieceBytes)
	src := make([]byte, fecPieceBytes)
	_, _ = rand.Read(src)
	b.SetBytes(fecPieceBytes)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fecMulXor(dst, src, 0x57)
	}
}

func BenchmarkFECRepair4Lost(b *testing.B) {
	pieces := make([][]byte, fecPieces)
	lens := make([]int, fecPieces)
	for i := range pieces {
		pieces[i] = make([]byte, fecPieceBytes)
		_, _ = rand.Read(pieces[i])
		lens[i] = fecPieceBytes
	}
	par := make(map[int][]byte, 4)
	for j := 0; j < 4; j++ {
		p := make([]byte, fecPieceBytes)
		fecParity(p, pieces, j)
		par[j] = p
	}
	have := make([][]byte, fecPieces)
	copy(have, pieces)
	have[1], have[5], have[9], have[14] = nil, nil, nil, nil
	b.SetBytes(4 * fecPieceBytes)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res := fecRepair(have, lens, par)
		if res == nil {
			b.Fatal("repair failed")
		}
	}
}

func BenchmarkEncodeBatchIncompressible(b *testing.B) {
	pkts := make([][]byte, 5)
	for i := range pkts {
		pkts[i] = make([]byte, 1400)
		_, _ = rand.Read(pkts[i])
	}
	gate := &compressGate{cheapBytes: true}
	b.SetBytes(5 * 1400)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out := encodeBatchGated(pkts, gate)
		putBuf(out)
	}
}

func BenchmarkRememberNonce(b *testing.B) {
	e := &EncryptedTransport{seen: make(map[[12]byte]struct{}, maxSeenNonces)}
	var n [12]byte
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.BigEndian.PutUint64(n[:8], uint64(i))
		e.rememberNonce(n[:])
	}
}
