//go:build xhysteria_interop && xhysteria_native && cgo && (linux || android)

package interop_test

import (
	"bytes"
	"crypto/tls"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/apernet/quic-go"
	"github.com/apernet/quic-go/http3"
	"github.com/apernet/quic-go/quicvarint"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol/tls/cert"
	hyproxy "github.com/xtls/xray-core/proxy/hysteria"
	hytransport "github.com/xtls/xray-core/transport/internet/hysteria"
	native "github.com/xtls/xray-core/transport/internet/xhysteria"
)

// A server can stop reading the request before the final response bytes and
// FIN arrive. Exercise the raw native engine so Go fallback cannot mask a bug.
func TestNativeClientDrainsResponseAfterStopSending(t *testing.T) {
	certificate, _ := cert.MustGenerate(nil, cert.CommonName("localhost"), cert.DNSNames("localhost"))
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Certificate})
	key := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: certificate.PrivateKey})
	pair, err := tls.X509KeyPair(ca, key)
	if err != nil {
		t.Fatal(err)
	}
	listen := func() *net.UDPConn {
		t.Helper()
		udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { udp.Close() })
		return udp
	}
	peer := listen()
	// Exceed the client bridge's credit window, forcing multiple read batches.
	body := bytes.Repeat([]byte("response-after-stop"), 16384)
	server := &http3.Server{
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{pair}},
		Handler:   http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(233) }),
		StreamDispatcher: func(ft http3.FrameType, stream *quic.Stream, err error) (bool, error) {
			if err != nil || ft != hytransport.FrameTypeTCPRequest {
				return false, nil
			}
			stream.SetDeadline(time.Now().Add(5 * time.Second))
			if _, err := quicvarint.Read(quicvarint.NewReader(stream)); err != nil {
				return true, err
			}
			if _, err := hyproxy.ReadTCPRequest(stream); err != nil {
				return true, err
			}
			if err := hyproxy.WriteTCPResponse(stream, true, ""); err != nil {
				return true, err
			}
			stream.CancelRead(0)
			if _, err := stream.Write(body); err != nil {
				return true, err
			}
			return true, stream.Close()
		},
	}
	go server.Serve(peer)
	t.Cleanup(func() { server.Close() })
	for _, bridge := range []string{"shared", "socket"} {
		t.Run(bridge, func(t *testing.T) {
			t.Setenv("XRAY_HYSTERIA_BRIDGE", bridge)
			udp := listen()
			file, err := udp.File()
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			cfg := native.Config{Peer: peer.LocalAddr().String(), ServerName: "localhost", Auth: auth, CAPEM: string(ca)}
			client, err := native.Start(t.Context(), cfg, file, udp.LocalAddr(), peer.LocalAddr(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			conn, err := client.Open(t.Context(), xnet.TCPDestination(xnet.LocalHostIP, 80))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			got, err := io.ReadAll(conn)
			if err != nil || !bytes.Equal(got, body) {
				t.Fatalf("response after STOP_SENDING: got %d bytes, want %d followed by EOF: %v", len(got), len(body), err)
			}
		})
	}
}
