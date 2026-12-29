//go:build !xray_slim || xray_server || xray_vmess

package core_test

import (
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/uuid"
	"github.com/xtls/xray-core/proxy/vmess"
	"github.com/xtls/xray-core/proxy/vmess/outbound"
)

func TestXrayCloseVMess(t *testing.T) {
	userID := uuid.New()
	testXrayClose(t, &outbound.Config{
		Receiver: &protocol.ServerEndpoint{
			Address: net.NewIPOrDomain(net.LocalHostIP),
			Port:    uint32(0),
			User: &protocol.User{
				Account: serial.ToTypedMessage(&vmess.Account{
					Id: userID.String(),
				}),
			},
		},
	})
}
