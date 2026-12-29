//go:build !xray_slim || xray_server || xray_vless_inbound

package core

import (
	"github.com/xtls/xray-core/common/serial"
	vlessinbound "github.com/xtls/xray-core/proxy/vless/inbound"
)

func init() {
	ProxyInbounds[serial.GetMessageType((*vlessinbound.Config)(nil))] = inboundCreator(vlessinbound.New)
}
