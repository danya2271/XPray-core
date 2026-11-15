package hysteria

import (
	"context"
	go_errors "errors"
	"io"
	"math/rand"
	"slices"

	"github.com/apernet/quic-go"
	"github.com/xtls/xray-core/app/policy"
	proxyman "github.com/xtls/xray-core/app/proxyman/outbound"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/signal"
	"github.com/xtls/xray-core/common/task"
	"github.com/xtls/xray-core/core/runtime"
	"github.com/xtls/xray-core/transport/internet/hysteria"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type Client struct {
	parent        *proxyman.Handler
	server        *protocol.ServerSpec
	policyManager *policy.Instance
}

func NewClient(ctx context.Context, config *ClientConfig) (*Client, error) {
	parent := proxyman.FromContext(ctx)
	instance := runtime.MustFromContext(ctx)
	streamSettings := parent.StreamSettings
	if streamSettings == nil {
		return nil, errors.New("not hysteria transport")
	}
	if _, ok := streamSettings.ProtocolSettings.(*hysteria.Config); !ok {
		return nil, errors.New("not hysteria transport")
	}
	if config.Server == nil {
		return nil, errors.New(`no target server found`)
	}
	server, err := protocol.NewServerSpecFromPB(config.Server)
	if err != nil {
		return nil, errors.New("failed to get server spec").Base(err)
	}

	return &Client{
		parent:        parent,
		server:        server,
		policyManager: instance.Policy,
	}, nil
}

func (c *Client) Process(ctx context.Context, link *buf.Link) error {
	outbounds := session.OutboundsFromContext(ctx)
	ob := outbounds[len(outbounds)-1]
	if !ob.Target.IsValid() {
		return errors.New("target not specified")
	}
	ob.Name = "hysteria"
	ob.CanSpliceCopy = 3
	target := ob.Target

	dialContext := hysteria.ContextWithNativeTarget(ctx, target)
	conn, err := c.parent.Transport.Dial(hysteria.ContextWithDatagram(dialContext, target.Network == net.Network_UDP), c.server.Destination)
	if err != nil {
		return errors.New("failed to find an available destination").Base(err)
	}
	conn = c.parent.WrapStatConn(conn)
	defer conn.Close()
	errors.LogInfo(ctx, "tunneling request to ", target, " via ", target.Network, ":", c.server.Destination.NetAddr())

	sessionPolicy := c.policyManager.ForLevel(0)
	ctx, cancel := context.WithCancel(ctx)
	timer := signal.CancelAfterInactivity(ctx, cancel, sessionPolicy.Timeouts.ConnectionIdle)

	if native, reader, writer, ok := nativeLink(conn); ok {
		defer cancel()
		requestDone := func() error {
			defer timer.SetTimeout(sessionPolicy.Timeouts.DownlinkOnly)
			if err := buf.Copy(link.Reader, writer, buf.UpdateActivity(timer)); err != nil {
				return err
			}
			if target.Network == net.Network_TCP {
				return native.CloseWrite()
			}
			return nil
		}
		responseDone := func() error {
			defer timer.SetTimeout(sessionPolicy.Timeouts.UplinkOnly)
			return buf.Copy(reader, link.Writer, buf.UpdateActivity(timer))
		}
		return task.Run(ctx, requestDone, task.OnSuccess(responseDone, task.Close(link.Writer)))
	}

	if target.Network == net.Network_TCP {
		requestDone := func() error {
			defer timer.SetTimeout(sessionPolicy.Timeouts.DownlinkOnly)
			bufferedWriter := buf.NewBufferedWriter(buf.NewWriter(conn))
			err := WriteTCPRequest(bufferedWriter, target.NetAddr())
			if err != nil {
				return errors.New("failed to write request").Base(err)
			}
			if err := bufferedWriter.SetBuffered(false); err != nil {
				return err
			}
			return buf.Copy(link.Reader, bufferedWriter, buf.UpdateActivity(timer))
		}

		responseDone := func() error {
			defer timer.SetTimeout(sessionPolicy.Timeouts.UplinkOnly)
			ok, msg, err := ReadTCPResponse(conn)
			if err != nil {
				return err
			}
			if !ok {
				return errors.New(msg)
			}
			return buf.Copy(buf.NewReader(conn), link.Writer, buf.UpdateActivity(timer))
		}

		responseDoneAndCloseWriter := task.OnSuccess(responseDone, task.Close(link.Writer))
		if err := task.Run(ctx, requestDone, responseDoneAndCloseWriter); err != nil {
			return errors.New("connection ends").Base(err)
		}

		return nil
	}

	if target.Network == net.Network_UDP {
		iConn := stat.TryUnwrapStatsConn(conn)
		_, ok := iConn.(*hysteria.InterConn)
		if !ok {
			return errors.New("udp requires hysteria udp transport")
		}

		requestDone := func() error {
			defer timer.SetTimeout(sessionPolicy.Timeouts.DownlinkOnly)

			writer := &UDPWriter{
				writer: conn,
				addr:   target.NetAddr(),
			}

			if err := buf.Copy(link.Reader, writer, buf.UpdateActivity(timer)); err != nil {
				return errors.New("failed to transport all UDP request").Base(err)
			}

			return nil
		}

		responseDone := func() error {
			defer timer.SetTimeout(sessionPolicy.Timeouts.UplinkOnly)

			reader := &UDPReader{
				reader: conn,
				df:     &Defragger{},
			}

			if err := buf.Copy(reader, link.Writer, buf.UpdateActivity(timer)); err != nil {
				return errors.New("failed to transport all UDP response").Base(err)
			}

			return nil
		}

		responseDoneAndCloseWriter := task.OnSuccess(responseDone, task.Close(link.Writer))
		if err := task.Run(ctx, requestDone, responseDoneAndCloseWriter); err != nil {
			return errors.New("connection ends").Base(err)
		}

		return nil
	}

	return nil
}

// UDPWriter is not safe for concurrent writes.
type UDPWriter struct {
	writer io.Writer
	addr   string
	buf    [buf.Size]byte

	// Last b.UDP and its NetAddr, which allocates on every call.
	lastUDP     net.Destination
	lastUDPAddr string
}

func (w *UDPWriter) SendMessage(msg *UDPMessage) error {
	packet := w.buf[:]
	if msg.Size() > len(packet) {
		packet = make([]byte, msg.Size())
	}
	msgN := msg.Serialize(packet)
	if msgN < 0 {
		return go_errors.New("failed to serialize UDP message")
	}
	n, err := w.writer.Write(packet[:msgN])
	if err == nil && n != msgN {
		return io.ErrShortWrite
	}
	return err
}

func (w *UDPWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	for i, b := range mb {
		addr := w.addr
		if b.UDP != nil {
			if *b.UDP != w.lastUDP {
				w.lastUDP = *b.UDP
				w.lastUDPAddr = b.UDP.NetAddr()
			}
			addr = w.lastUDPAddr
		}

		msg := &UDPMessage{
			FragCount: 1,
			Addr:      addr,
			Data:      b.Bytes(),
		}
		if len(msg.Data) > hysteria.MaxUDPSize {
			buf.ReleaseMulti(mb[i:])
			return go_errors.New("UDP datagram exceeds maximum size")
		}

		err := w.SendMessage(msg)
		if errTooLarge, ok := go_errors.AsType[*quic.DatagramTooLargeError](err); ok {
			msg.PacketID = uint16(rand.Intn(0xFFFF)) + 1
			fMsgs := FragUDPMessage(msg, int(errTooLarge.MaxDatagramPayloadSize))
			if len(fMsgs) == 0 {
				buf.ReleaseMulti(mb[i:])
				return go_errors.New("UDP datagram cannot be fragmented to fit QUIC payload")
			}
			for _, fMsg := range fMsgs {
				err := w.SendMessage(&fMsg)
				if err != nil {
					buf.ReleaseMulti(mb[i:])
					return err
				}
			}
		} else if err != nil {
			buf.ReleaseMulti(mb[i:])
			return err
		}

		b.Release()
	}

	return nil
}

// UDPReader is not safe for concurrent reads.
type UDPReader struct {
	reader   io.Reader
	df       *Defragger
	firstBuf *buf.Buffer

	// Last message address and its parsed destination.
	lastAddr string
	lastDest net.Destination

	packet [hysteria.MaxDatagramFrameSize]byte
	msg    UDPMessage
}

func (r *UDPReader) ReadFrom(p []byte) (n int, addr *net.Destination, err error) {
	for {
		readBuf := p
		if len(readBuf) < hysteria.MaxDatagramFrameSize {
			readBuf = r.packet[:]
		}

		n, err := r.reader.Read(readBuf)
		if err != nil {
			return 0, nil, err
		}

		if err := parseUDPMessage(readBuf[:n], r.lastAddr, &r.msg); err != nil {
			continue
		}
		msg := &r.msg
		if msg.FragCount > 1 {
			// The defragger keeps fragments between calls, so they must not alias packet.
			frag := *msg
			frag.Data = slices.Clone(msg.Data)
			msg = &frag
		}

		dfMsg := r.df.Feed(msg)
		if dfMsg == nil {
			continue
		}

		if dfMsg.Addr != r.lastAddr {
			dest, err := net.ParseDestination("udp:" + dfMsg.Addr)
			if err != nil {
				continue
			}
			r.lastAddr = dfMsg.Addr
			r.lastDest = dest
		}

		if len(p) < len(dfMsg.Data) {
			continue
		}

		// Callers can rewrite the packet destination in place.
		dest := r.lastDest
		return copy(p, dfMsg.Data), &dest, nil
	}
}

func (r *UDPReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	if r.firstBuf != nil {
		mb := buf.MultiBuffer{r.firstBuf}
		r.firstBuf = nil
		return mb, nil
	}
	b := buf.New()
	b.Resize(0, buf.Size)
	n, addr, err := r.ReadFrom(b.Bytes())
	if err != nil {
		b.Release()
		return nil, err
	}
	b.Resize(0, int32(n))
	b.UDP = addr
	return buf.MultiBuffer{b}, nil
}
