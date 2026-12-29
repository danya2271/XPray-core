package socks_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/testing/servers/tcp"
	"github.com/xtls/xray-core/testing/servers/udp"
)

// The XUDP fixture disables UDP ASSOCIATE on the remote SOCKS listener: only
// an authenticated TCP CONNECT can reach the echo server from the client.
func TestSocksDatagramRoundTrip(t *testing.T) {
	echo := udp.Server{MsgProcessor: func(b []byte) []byte { return b }}
	destination, err := echo.Start()
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	for _, tc := range []struct {
		name, settings, mux string
		xudp                bool
	}{
		{"XUDP", `{"address":"127.0.0.1","port":%d,"user":"u","pass":"p","multiplex":{"xudpMaxInnerConns":8,"xudpProxyUDP443":"allow"}}`, "", true},
		{"SavedXUDP", `{"servers":[{"address":"127.0.0.1","port":%d,"users":[{"user":"u","pass":"p"}]}]}`, `,"mux":{"enabled":true,"concurrency":-1,"xudpConcurrency":8,"xudpProxyUDP443":"allow"}`, true},
		{"UDPAssociate", `{"address":"127.0.0.1","port":%d,"user":"u","pass":"p"}`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			port := tcp.PickPort()
			server, err := core.StartInstance("json", []byte(fmt.Sprintf(`{
                "inbounds":[{"listen":"127.0.0.1","port":%d,"protocol":"socks","settings":{
                    "auth":"password","accounts":[{"user":"u","pass":"p"}],"udp":%t,"xudp":%t}}],
                "outbounds":[{"protocol":"freedom","settings":{"firewall":[{"action":"allow"}]}}]}`, port, !tc.xudp, tc.xudp)))
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close()
			client, err := core.StartInstance("json", []byte(`{"outbounds":[{"protocol":"socks","settings":`+fmt.Sprintf(tc.settings, port)+tc.mux+`}]}`))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			conn, err := core.Dial(ctx, client, destination)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			context.AfterFunc(ctx, func() { conn.Close() })
			for _, msg := range []string{"first packet", "second packet"} {
				if _, err := conn.Write([]byte(msg)); err != nil {
					t.Fatal(err)
				}
				var reply [64]byte
				n, err := conn.Read(reply[:])
				if err != nil || string(reply[:n]) != msg {
					t.Fatalf("echo %q: %v", reply[:n], err)
				}
			}
		})
	}
}
