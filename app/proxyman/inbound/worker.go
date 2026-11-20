package inbound

import (
	"context"
	"github.com/xtls/xray-core/transport/internet/handoff"
	"github.com/xtls/xray-core/transport/internet/hysteria"
	"sync"
	"sync/atomic"

	c "github.com/xtls/xray-core/common/ctx"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type inboundWorker struct {
	gateway       net.Destination
	handler       *AlwaysOnInboundHandler
	listenFunc    internet.ListenFunc
	cancel        context.CancelFunc
	closeListener func() error
}

func (w *inboundWorker) Start() error {
	// Each worker owns one listener and shares its lifetime with that listener.
	workerCtx, cancel := context.WithCancel(w.handler.Ctx)
	ctx := workerCtx
	if provider, ok := w.handler.Proxy.(interface {
		ListenerContext(context.Context) context.Context
	}); ok {
		ctx = provider.ListenerContext(ctx)
	}

	var listener internet.Listener
	var err error
	if w.gateway.Network == net.Network_UDP {
		if handoff.FromContext(ctx) != nil {
			cancel()
			return errors.New("handoff is not supported for UDP inbound ", w.handler.Tag)
		}
		listener, err = w.listenUDP(ctx)
	} else {
		handler := func(ctx context.Context, conn stat.Connection) {
			if w.gateway.Network != net.Network_UNIX {
				ctx = internet.CaptureOriginalDestination(ctx, conn, w.handler.StreamSettings.SocketSettings)
			}
			go w.handle(ctx, conn)
		}
		listener, err = w.listenStream(ctx, handler)
		if err != nil {
			if w.gateway.Network == net.Network_UNIX {
				err = errors.New("failed to listen on unix address: ", w.gateway.Address).Base(err)
			} else {
				err = errors.New("failed to listen on address: ", w.gateway.Address, ":", w.gateway.Port).Base(err)
			}
		}
	}
	if err != nil {
		cancel()
		if listener != nil {
			_ = listener.Close()
		}
		return err
	}
	w.cancel = cancel
	closeListener := sync.OnceValue(listener.Close)
	w.closeListener = closeListener
	context.AfterFunc(workerCtx, func() { _ = closeListener() })
	return nil
}

func (w *inboundWorker) Close() error {
	if w.closeListener == nil {
		return nil
	}
	w.cancel()
	return w.closeListener()
}

func (w *inboundWorker) handle(connCtx context.Context, conn stat.Connection) {
	ctx, cancel := context.WithCancel(connCtx)
	closeConn := conn.Close
	stop := context.AfterFunc(ctx, func() { _ = closeConn() })
	defer func() {
		stopped := stop()
		cancel()
		if stopped {
			_ = closeConn()
		}
	}()
	if ctx.Err() != nil {
		return
	}
	ctx = c.ContextWithID(ctx, session.NewID())

	target, _ := internet.OriginalDestinationFromContext(ctx)
	if w.gateway.Network == net.Network_TCP && target.IsValid() && w.isLoopback(target) {
		errors.LogError(ctx, "loopback connection detected")
		return
	}

	inbound := &session.Inbound{
		Source:  net.DestinationFromAddr(conn.RemoteAddr()),
		Local:   net.DestinationFromAddr(conn.LocalAddr()),
		Gateway: w.gateway,
		Tag:     w.handler.Tag,
	}
	if w.gateway.Network != net.Network_UDP {
		if w.handler.UplinkCounter != nil || w.handler.DownlinkCounter != nil {
			conn = &stat.CounterConnection{
				Connection:   conn,
				ReadCounter:  w.handler.UplinkCounter,
				WriteCounter: w.handler.DownlinkCounter,
			}
		}
		inbound.Conn = conn
	}
	ctx = session.ContextWithInbound(ctx, inbound)
	ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{{Target: target}})
	ctx = session.ContextWithContent(ctx, &session.Content{SniffingRequest: w.handler.SniffingRequest})
	if err := w.handler.Proxy.Process(ctx, w.gateway.Network, conn, w.handler.dispatcher); err != nil {
		errors.LogInfoInner(ctx, err, "connection ends")
	}
}

func (w *inboundWorker) isLoopback(target net.Destination) bool {
	if target.Port != w.gateway.Port {
		return false
	}
	address := w.gateway.Address
	if address == net.AnyIP || address == net.AnyIPv6 {
		return IsLocal(target.Address.IP())
	}
	if address.Family().IsDomain() && address.Domain() == "localhost" {
		address = net.LocalHostIP
	}
	return address == target.Address
}

func IsLocal(ip net.IP) bool {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return false
	}
	for _, addr := range addrs {
		if ipnet, ok := addr.(*net.IPNet); ok && ipnet.IP.Equal(ip) {
			return true
		}
	}
	return false
}

func (w *inboundWorker) listenStream(ctx context.Context, handler internet.ConnHandler) (hubOwned internet.Listener, err error) {
	err = func() error {
		var managed *handoff.Generation
		if w.gateway.Network == net.Network_UNIX {
			managed = handoff.FromContext(ctx)
			if managed != nil {
				if w.handler.StreamSettings.ProtocolName != "splithttp" || !w.gateway.Address.Family().IsDomain() ||
					(w.handler.StreamSettings.FinalMask.HasTCPMasks()) ||
					(w.handler.StreamSettings.SocketSettings != nil && w.handler.StreamSettings.SocketSettings.AcceptProxyProtocol) {
					return errors.New("handoff is not supported for Unix inbound ", w.handler.Tag)
				}
				gate, err := managed.ClaimUnix(w.handler.Tag, w.gateway.Address.Domain())
				if err != nil {
					return err
				}
				ctx = handoff.WithTCPListener(ctx, gate)
			}
		} else if generation := handoff.FromContext(ctx); generation != nil {
			if w.handler.StreamSettings.ProtocolName == "hysteria" {
				if w.gateway.Address.Family().IsDomain() || w.handler.receiverConfig.ReceiveOriginalDestination {
					return errors.New("managed Hysteria inbound needs a numeric IP and no original destination socket option")
				}
				var applicationWork atomic.Int64
				err := generation.AttachUDP(w.handler.Tag, int(w.gateway.Port), w.gateway.Address.IP(), func(packet net.PacketConn, key [16]byte, slot byte, batch bool) (func() handoff.UDPConnectionStatus, error) {
					hub, err := hysteria.ListenGenerationWithBatch(ctx, w.gateway.Address, w.gateway.Port, w.handler.StreamSettings, func(connCtx context.Context, conn stat.Connection) {
						applicationWork.Add(1)
						go func() { defer applicationWork.Add(-1); w.handle(connCtx, conn) }()
					}, packet, key, slot, batch)
					if err != nil {
						return nil, err
					}
					listener, ok := hub.(hysteria.GenerationListener)
					if !ok {
						hub.Close()
						return nil, errors.New("managed Hysteria listener does not report generation connections")
					}
					hubOwned = listener
					return listener.GenerationStatus, nil
				})
				if err != nil {
					return err
				}
				if drainer, ok := hubOwned.(interface{ TryDrainGeneration([16]byte) (bool, error) }); ok {
					if err := generation.AttachUDPDrain(w.handler.Tag, int(w.gateway.Port), func(token [16]byte) (bool, error) {
						ready, err := drainer.TryDrainGeneration(token)
						return ready && applicationWork.Load() == 0, err
					}); err != nil {
						return err
					}
				}
				if releaser, ok := hubOwned.(interface{ ReleaseGenerationReceive() ([]byte, error) }); ok {
					if owner, ok := hubOwned.(interface{ AcquireGenerationReceive([16]byte) (bool, error) }); ok {
						if err := generation.AttachUDPAcquire(w.handler.Tag, int(w.gateway.Port), owner.AcquireGenerationReceive); err != nil {
							return err
						}
					}
					return generation.AttachUDPReceiveRelease(w.handler.Tag, int(w.gateway.Port), releaser.ReleaseGenerationReceive)
				}
				return nil
			} else if w.handler.StreamSettings.ProtocolName == "grpc" || w.handler.StreamSettings.ProtocolName == "splithttp" {
				if (w.handler.StreamSettings.FinalMask.HasTCPMasks()) || w.handler.receiverConfig.ReceiveOriginalDestination ||
					(w.handler.StreamSettings.SocketSettings != nil && (w.handler.StreamSettings.SocketSettings.AcceptProxyProtocol || w.handler.StreamSettings.SocketSettings.Tproxy != internet.SocketConfig_Off)) {
					return errors.New("unsupported listener options for managed stream inbound ", w.handler.Tag)
				}
				if w.gateway.Address.Family().IsDomain() {
					return errors.New("managed stream inbound requires a numeric IP: ", w.handler.Tag)
				}
				gate, err := generation.ClaimTCP(w.handler.Tag, w.gateway.Address.IP(), int(w.gateway.Port))
				if err != nil {
					return err
				}
				ctx = handoff.WithTCPListener(ctx, gate)
				managed = generation
			} else if w.handler.Tag != "api" || w.handler.StreamSettings.ProtocolName != "tcp" || w.gateway.Address.Family().IsDomain() || !w.gateway.Address.IP().IsLoopback() {
				// A private management API may be generation-local. Public
				// transports must all have a real admission and drain mechanism.
				return errors.New("handoff is not supported for TCP inbound ", w.handler.Tag, " (", w.handler.StreamSettings.ProtocolName, ")")
			}
		}

		hub, err := w.listenFunc(ctx, w.gateway.Address, w.gateway.Port, w.handler.StreamSettings, handler)
		if err != nil {
			return err
		}
		hubOwned = hub
		if managed != nil {
			if err := attachHandoff(managed, w.handler.Tag, int(w.gateway.Port), hub); err != nil {

				return err
			}
		}
		return nil
	}()
	return
}
func attachHandoff(g *handoff.Generation, tag string, port int, hub internet.Listener) error {
	if xhttp, ok := hub.(handoff.XHTTP); ok {
		return g.AttachXHTTP(tag, port, xhttp)
	}
	if drainer, ok := hub.(interface{ Drain() error }); ok {
		return g.AttachDrain(tag, port, drainer.Drain)
	}
	return errors.New("managed inbound has no drain operation ", tag)
}
