package tunnel

import (
	"testing"

	"gvisor.dev/gvisor/pkg/tcpip"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv4"
	"gvisor.dev/gvisor/pkg/tcpip/stack"
	"gvisor.dev/gvisor/pkg/tcpip/transport/tcp"
	"gvisor.dev/gvisor/pkg/tcpip/transport/udp"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

type windowTransport struct {
	pipeTransport
	inflight int
}

func (w *windowTransport) InflightBytes() int { return w.inflight }

var _ transport.WindowHinter = (*windowTransport)(nil)

func windowStack(t *testing.T) *stack.Stack {
	t.Helper()
	s := stack.New(stack.Options{
		NetworkProtocols:   []stack.NetworkProtocolFactory{ipv4.NewProtocol},
		TransportProtocols: []stack.TransportProtocolFactory{tcpProtocol(), udp.NewProtocol},
	})
	t.Cleanup(s.Close)
	return s
}

func bufferRanges(t *testing.T, s *stack.Stack) (rcv tcpip.TCPReceiveBufferSizeRangeOption, snd tcpip.TCPSendBufferSizeRangeOption) {
	t.Helper()
	if err := s.TransportProtocolOption(tcp.ProtocolNumber, &rcv); err != nil {
		t.Fatal(err)
	}
	if err := s.TransportProtocolOption(tcp.ProtocolNumber, &snd); err != nil {
		t.Fatal(err)
	}
	return rcv, snd
}

// A slow carrier's window fixes the receive buffer at twice itself - gVisor
// offers the peer half of what is free in the buffer, and never grows a
// range of one value - and the send buffer, which holds what is sent and not
// acknowledged too, at one to two times itself.
func TestTuneTCPWindowSizesTheBuffersToTheCarrier(t *testing.T) {
	s := windowStack(t)
	TuneTCPWindow(s, 10935)
	rcv, snd := bufferRanges(t, s)
	want := (tcpip.TCPReceiveBufferSizeRangeOption{Min: 21870, Default: 21870, Max: 21870})
	if rcv != want {
		t.Fatalf("receive buffers %+v, want %+v", rcv, want)
	}
	wantSend := (tcpip.TCPSendBufferSizeRangeOption{Min: 10935, Default: 10935, Max: 21870})
	if snd != wantSend {
		t.Fatalf("send buffers %+v, want %+v", snd, wantSend)
	}
}

// Without a hint - none at all, or too small to be a window of - the buffers
// stay those of a fast path.
func TestTuneTCPWindowKeepsTheUsualBuffersWithoutAHint(t *testing.T) {
	usual := tcpip.TCPReceiveBufferSizeRangeOption{Min: TCPBufMin, Default: TCPBufDefault, Max: TCPBufMax}
	usualSend := tcpip.TCPSendBufferSizeRangeOption{Min: TCPBufMin, Default: TCPBufDefault, Max: TCPBufMax}
	for _, inflight := range []int{0, tcpInflightFloor - 1} {
		s := windowStack(t)
		TuneTCPWindow(s, inflight)
		rcv, snd := bufferRanges(t, s)
		if rcv != usual || snd != usualSend {
			t.Fatalf("hint %d: receive %+v, send %+v; want the usual buffers", inflight, rcv, snd)
		}
	}
	s := windowStack(t)
	TuneTCP(s)
	rcv, snd := bufferRanges(t, s)
	if rcv != usual || snd != usualSend {
		t.Fatalf("TuneTCP: receive %+v, send %+v; want the usual buffers", rcv, snd)
	}
}

func TestTunnelInflightFollowsTheCarrier(t *testing.T) {
	t.Setenv("OPENFLUX_TCP_WINDOW", "")
	if got := tunnelInflight(&pipeTransport{}); got != 0 {
		t.Fatalf("a transport that says nothing: %d, want no hint", got)
	}
	if got := tunnelInflight(&windowTransport{inflight: 10935}); got != 10935 {
		t.Fatalf("a slow carrier: %d, want its own 10935", got)
	}
	t.Setenv("OPENFLUX_TCP_WINDOW", "4096")
	if got := tunnelInflight(&pipeTransport{}); got != 4096 {
		t.Fatalf("a forced window: %d, want 4096", got)
	}
}

// The window is only ever raised: a smaller range under a connection that is
// sending stopped it for good (see watchMTU), so a carrier that comes to
// declare less, or nothing, is not heard.
func TestTheWindowIsOnlyEverRaised(t *testing.T) {
	for _, c := range []struct {
		applied, want int
		raise         bool
	}{
		{0, 524288, true},       // the first hint
		{524288, 252978, false}, // a stock of calls spent
		{252978, 524288, true},  // ...and back
		{32805, 0, false},       // a carrier that declares nothing from now on
		{4096, 4096, false},
	} {
		want, raise := windowToApply(c.applied, c.want)
		if raise != c.raise || raise && want != c.want {
			t.Fatalf("applied %d, declared %d: got %d, %v", c.applied, c.want, want, raise)
		}
	}
}
