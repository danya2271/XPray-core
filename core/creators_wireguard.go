//go:build !xray_slim || xray_server || xray_wireguard

package core

import (
	"context"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/proxy/wireguard"
)

func init() {
	ProxyInbounds[serial.GetMessageType((*wireguard.DeviceConfig)(nil))] = inboundCreator(func(ctx context.Context, cfg *wireguard.DeviceConfig) (*wireguard.Server, error) {
		if cfg.IsClient {
			return nil, errors.New("WireGuard inbound requires a server configuration")
		}
		return wireguard.NewServer(ctx, cfg)
	})
	ProxyOutbounds[serial.GetMessageType((*wireguard.DeviceConfig)(nil))] = outboundCreator(func(ctx context.Context, cfg *wireguard.DeviceConfig) (*wireguard.Handler, error) {
		if !cfg.IsClient {
			return nil, errors.New("WireGuard outbound requires a client configuration")
		}
		return wireguard.NewClient(ctx, cfg)
	})
}
