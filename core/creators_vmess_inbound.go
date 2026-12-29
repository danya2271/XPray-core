//go:build !xray_slim || xray_server || xray_vmess_inbound

package core

import (
	"github.com/xtls/xray-core/common/serial"
	vmessinbound "github.com/xtls/xray-core/proxy/vmess/inbound"
)

func init() {
	ProxyInbounds[serial.GetMessageType((*vmessinbound.Config)(nil))] = inboundCreator(vmessinbound.New)
}
