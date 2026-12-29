//go:build !xray_slim || xray_server || xray_loopback

package core

import (
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/proxy/loopback"
)

func init() {
	ProxyOutbounds[serial.GetMessageType((*loopback.Config)(nil))] = outboundCreator(loopback.New)
}
