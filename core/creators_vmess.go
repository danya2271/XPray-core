//go:build !xray_slim || xray_server || xray_vmess

package core

import (
	"github.com/xtls/xray-core/common/serial"
	vmessoutbound "github.com/xtls/xray-core/proxy/vmess/outbound"
)

func init() {
	ProxyOutbounds[serial.GetMessageType((*vmessoutbound.Config)(nil))] = outboundCreator(vmessoutbound.New)
}
