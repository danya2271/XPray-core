//go:build xray_slim && !xray_server && !xray_api && !xray_vmess_inbound && !xray_vless_inbound

package core

import (
	"testing"

	"github.com/xtls/xray-core/common/serial"
)

func TestSlimClientRegistry(t *testing.T) {
	for _, name := range []string{"xray.proxy.vmess.inbound.Config", "xray.proxy.vless.inbound.Config"} {
		if _, ok := ProxyInbounds[name]; ok {
			t.Errorf("unexpected server inbound: %s", name)
		}
	}
	for _, name := range []string{"xray.proxy.vless.outbound.Config", "xray.proxy.trojan.ClientConfig", "xray.proxy.hysteria.ClientConfig"} {
		if _, ok := ProxyOutbounds[name]; !ok {
			t.Errorf("missing client outbound: %s", name)
		}
	}
	if _, ok := Transports["grpc"]; !ok {
		t.Fatal("excluding the management API also removed the gRPC transport")
	}
	if _, err := decodeApps(&Config{App: []*serial.TypedMessage{{Type: "xray.app.commander.Config"}}}); err == nil {
		t.Fatal("slim client accepted management API configuration")
	}
}
