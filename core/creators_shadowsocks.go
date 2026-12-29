//go:build !xray_slim || xray_server || xray_shadowsocks

package core

import (
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/proxy/shadowsocks"
	"github.com/xtls/xray-core/proxy/shadowsocks_2022"
)

func init() {
	ProxyInbounds[serial.GetMessageType((*shadowsocks.ServerConfig)(nil))] = inboundCreator(shadowsocks.NewServer)
	ProxyOutbounds[serial.GetMessageType((*shadowsocks.ClientConfig)(nil))] = outboundCreator(shadowsocks.NewClient)
	ProxyInbounds[serial.GetMessageType((*shadowsocks_2022.ServerConfig)(nil))] = inboundCreator(shadowsocks_2022.NewServer)
	ProxyInbounds[serial.GetMessageType((*shadowsocks_2022.MultiUserServerConfig)(nil))] = inboundCreator(shadowsocks_2022.NewMultiServer)
	ProxyInbounds[serial.GetMessageType((*shadowsocks_2022.RelayServerConfig)(nil))] = inboundCreator(shadowsocks_2022.NewRelayServer)
	ProxyOutbounds[serial.GetMessageType((*shadowsocks_2022.ClientConfig)(nil))] = outboundCreator(shadowsocks_2022.NewClient)
}
