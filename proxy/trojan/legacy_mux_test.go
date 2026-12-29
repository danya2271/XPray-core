package trojan

import (
	"bytes"
	"context"
	"errors"
	stdnet "net"
	"testing"
	"time"

	"github.com/xtls/xray-core/app/policy"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/proxy/vless/multiplex"
)

type muxDispatch struct {
	target net.Destination
	user   *protocol.MemoryUser
}

type muxRecorder chan muxDispatch

func (r muxRecorder) Dispatch(ctx context.Context, dest net.Destination) (*buf.Link, error) {
	r <- muxDispatch{dest, session.InboundFromContext(ctx).User}
	return nil, errors.New("test: ordinary connection")
}

func (r muxRecorder) DispatchLink(ctx context.Context, dest net.Destination, link *buf.Link) error {
	r <- muxDispatch{dest, session.InboundFromContext(ctx).User}
	return nil
}

func TestLegacyMux(t *testing.T) {
	marker := net.TCPDestination(net.DomainAddress("v1.mux.cool"), 9527)
	other := net.TCPDestination(marker.Address, 9528)
	tcp := net.TCPDestination(net.LocalHostIP, 1234)
	udp := net.UDPDestination(net.LocalHostIP, 4321)
	for _, tc := range []struct {
		name                string
		target, inner, want net.Destination
		password            string
	}{
		{"TCP", marker, tcp, tcp, "test"},
		{"UDP", marker, udp, udp, "test"},
		{"ordinary port", other, tcp, other, "test"},
		{"unauthorized", marker, tcp, net.Destination{}, "wrong"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := session.ContextWithInbound(t.Context(), &session.Inbound{})
			server := &Server{policyManager: &policy.Instance{}, validator: NewValidator(ctx)}
			account, _ := (&Account{Password: "test"}).AsAccount()
			user := &protocol.MemoryUser{Email: "test@example.org", Account: account}
			if err := server.validator.Add(user); err != nil {
				t.Fatal(err)
			}
			// Old clients may send both headers together with the first frame.
			var request bytes.Buffer
			caller, _ := (&Account{Password: tc.password}).AsAccount()
			writer := ConnWriter{Writer: &request, Target: tc.target, Account: caller.(*MemoryAccount)}
			frame := buf.New()
			defer frame.Release()
			meta := multiplex.FrameMetadata{SessionID: 1, SessionStatus: multiplex.SessionStatusNew, Target: tc.inner}
			if err := meta.WriteTo(frame); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.Write(frame.Bytes()); err != nil {
				t.Fatal(err)
			}
			client, conn := stdnet.Pipe()
			defer conn.Close()
			defer client.Close()
			deadline := time.Now().Add(3 * time.Second)
			client.SetDeadline(deadline)
			dispatched := make(muxRecorder, 1)
			done := make(chan error, 1)
			go func() { done <- server.Process(ctx, net.Network_TCP, conn, dispatched) }()
			if _, err := client.Write(request.Bytes()); err != nil {
				t.Fatal(err)
			}
			if tc.password == "wrong" {
				select {
				case err := <-done:
					if err == nil || len(dispatched) != 0 {
						t.Fatal("invalid credentials admitted")
					}
				case <-time.After(time.Until(deadline)):
					t.Fatal("did not reject invalid password")
				}
				return
			}
			select {
			case got := <-dispatched:
				if got.target != tc.want || got.user != user {
					t.Fatalf("unexpected dispatch: %+v", got)
				}
			case <-time.After(time.Until(deadline)):
				t.Fatal("no dispatch")
			}
			client.Close()
			select {
			case <-done:
			case <-time.After(time.Until(deadline)):
				t.Fatal("server did not stop after EOF")
			}
		})
	}
}
