package splithttp

import (
	"context"
	stdErrors "errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apernet/quic-go/http3"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	xctx "github.com/xtls/xray-core/common/ctx"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/http2"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/signal/done"
)

var networkDiagSequence atomic.Uint64

func nextNetworkDiagSample() uint64 {
	if os.Getenv("XRAY_NET_DIAG") != "1" {
		return 0
	}
	sequence := networkDiagSequence.Add(1)
	if sequence%8 != 0 {
		return 0
	}
	return sequence
}

func networkDiagError(err error) string {
	var requestErr *url.Error
	if stdErrors.As(err, &requestErr) {
		err = requestErr.Err
	}
	message := strings.ReplaceAll(err.Error(), "\n", " ")
	if len(message) > 160 {
		message = message[:160]
	}
	return message
}

// interface to abstract between use of browser dialer, vs net/http
type DialerClient interface {
	IsClosed() bool

	// ctx, url, sessionId, body, uploadOnly
	OpenStream(context.Context, string, string, io.Reader, bool) (io.ReadCloser, net.Addr, net.Addr, error)

	// ctx, url, sessionId, seqStr, body, contentLength
	PostPacket(context.Context, string, string, string, buf.MultiBuffer) error
}

// implements splithttp.DialerClient in terms of direct network connections
type DefaultDialerClient struct {
	ctx             context.Context
	cancel          context.CancelFunc
	transportConfig *Config
	httpVersion     string
	client          *http.Client
	closed          atomic.Bool

	// Raw HTTP/1.1 connections for packet-up.
	uploadRawPool  *sync.Pool
	dialUploadConn http2.DialFunc
}

func (c *DefaultDialerClient) IsClosed() bool {
	return c.closed.Load()
}

func (c *DefaultDialerClient) OpenStream(ctx context.Context, url string, sessionId string, body io.Reader, uploadOnly bool) (wrc io.ReadCloser, remoteAddr, localAddr net.Addr, err error) {
	diagID := nextNetworkDiagSample()
	startedAt := time.Now()
	// this is done when the TCP/UDP connection to the server was established,
	// and we can unblock the Dial function and print correct net addresses in
	// logs
	gotConn := done.New()
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(connInfo httptrace.GotConnInfo) {
			remoteAddr = connInfo.Conn.RemoteAddr()
			localAddr = connInfo.Conn.LocalAddr()
			if diagID != 0 {
				fmt.Printf(
					"[XRAY_NET_DIAG][XHTTP] id=%d event=got_conn version=%s mode=%s wait_ms=%d reused=%t idle_ms=%d\n",
					diagID,
					c.httpVersion,
					c.transportConfig.Mode,
					time.Since(startedAt).Milliseconds(),
					connInfo.Reused,
					connInfo.IdleTime.Milliseconds(),
				)
			}
			gotConn.Close()
		},
		GotFirstResponseByte: func() {
			if diagID != 0 {
				fmt.Printf(
					"[XRAY_NET_DIAG][XHTTP] id=%d event=first_byte version=%s ttfb_ms=%d\n",
					diagID,
					c.httpVersion,
					time.Since(startedAt).Milliseconds(),
				)
			}
		},
	})

	method := "GET" // stream-down
	if body != nil {
		method = c.transportConfig.GetNormalizedUplinkHTTPMethod() // stream-up/one
	}
	reqCtx, cancelReq := xctx.ContextWithParents(context.WithoutCancel(ctx), c.ctx)
	req, err := http.NewRequestWithContext(reqCtx, method, url, body)
	if err != nil {
		cancelReq()
		errors.LogInfoInner(ctx, err, "failed to create HTTP request for "+url)
		return nil, nil, nil, err
	}
	c.transportConfig.FillStreamRequest(req, sessionId, "")

	wrc = &WaitReadCloser{wait: done.New(), cancel: cancelReq}
	go func() {
		resp, err := c.client.Do(req)
		if err != nil {
			if !uploadOnly { // stream-down is enough
				c.closed.Store(true)
				errors.LogInfoInner(ctx, err, "failed to "+method+" "+url)
			}
			gotConn.Close()
			common.Close(body)
			wrc.Close()
			return
		}
		if resp.StatusCode != 200 && !uploadOnly {
			errors.LogInfo(ctx, "unexpected status ", resp.StatusCode)
		}
		if resp.StatusCode != 200 || uploadOnly { // stream-up
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close() // if it is called immediately, the upload will be interrupted also
			common.Close(body)
			wrc.Close()
			return
		}
		wrc.(*WaitReadCloser).Set(resp.Body)
	}()

	<-gotConn.Wait()
	return
}

func (c *DefaultDialerClient) PostPacket(ctx context.Context, url string, sessionId string, seqStr string, payload buf.MultiBuffer) error {
	diagID := nextNetworkDiagSample()
	diagStatusCode := 0
	diagRequestError := false
	diagError := ""
	if diagID != 0 {
		startedAt := time.Now()
		payloadBytes := payload.Len()
		defer func() {
			fmt.Printf(
				"[XRAY_NET_DIAG][XHTTP] id=%d event=upload version=%s bytes=%d status_code=%d request_error=%t error=%q duration_ms=%d\n",
				diagID,
				c.httpVersion,
				payloadBytes,
				diagStatusCode,
				diagRequestError,
				diagError,
				time.Since(startedAt).Milliseconds(),
			)
		}()
	}

	method := c.transportConfig.GetNormalizedUplinkHTTPMethod()
	reqCtx, cancelReq := xctx.ContextWithParents(context.WithoutCancel(ctx), c.ctx)
	req, err := http.NewRequestWithContext(reqCtx, method, url, nil)
	if err != nil {
		cancelReq()
		diagRequestError = true
		diagError = networkDiagError(err)
		buf.ReleaseMulti(payload)
		return err
	}

	dialH1 := c.dialUploadConn
	if t, ok := c.client.Transport.(*http2.ALPNTransport); ok {
		dialH1, err = t.HTTP1Dialer(req.Context())
		if err != nil {
			c.closed.Store(true)
			cancelReq()
			buf.ReleaseMulti(payload)
			return err
		}
	}

	if dialH1 == nil {
		defer cancelReq()
		if c.preparePacketRequest(req, sessionId, seqStr, payload) {
			// The transport can close Body after Do returns, or ask for
			// a replay after closing the first reader. Keep one reference
			// for Do and one for each outstanding reader.
			packet := &packetPayload{buffers: payload, refs: 1}
			defer packet.release()
			req.GetBody = packet.open
			req.Body, _ = packet.open()
		}
		resp, err := c.client.Do(req)
		if err != nil {
			diagRequestError = true
			diagError = networkDiagError(err)
			c.closed.Store(true)
			common.Close(req.Body)
			return err
		}
		diagStatusCode = resp.StatusCode

		io.Copy(io.Discard, resp.Body)
		defer resp.Body.Close()

		if resp.StatusCode != 200 {
			diagRequestError = true
			return errors.New("bad status code:", resp.Status)
		}
	} else {
		// HTTP/1.1 upload connections are pooled across PostPacket calls, so do not cancel reqCtx on return.
		replayBody := c.preparePacketRequest(req, sessionId, seqStr, payload)
		if replayBody {
			defer buf.ReleaseMulti(payload)
		}

		var uploadConn any
		var h1UploadConn *H1Conn

		for {
			uploadConn = c.uploadRawPool.Get()
			newConnection := uploadConn == nil
			if newConnection {
				newConn, err := dialH1(reqCtx)
				if err != nil {
					return err
				}
				h1UploadConn = NewH1Conn(newConn)
				uploadConn = h1UploadConn
			} else {
				h1UploadConn = uploadConn.(*H1Conn)

				// TODO: Replace 0 here with a config value later
				// Or add some other condition for optimization purposes
				if h1UploadConn.UnreadedResponsesCount > 0 {
					resp, err := http.ReadResponse(h1UploadConn.RespBufReader, req)
					if err != nil {
						c.closed.Store(true)
						h1UploadConn.Close()
						return fmt.Errorf("error while reading response: %s", err.Error())
					}
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					h1UploadConn.UnreadedResponsesCount--
					if resp.StatusCode != 200 {
						h1UploadConn.Close()
						return fmt.Errorf("got non-200 error response code: %d", resp.StatusCode)
					}
				}
			}

			if replayBody {
				req.Body = &replayMultiBufferBody{payload: payload}
			}
			err := req.Write(h1UploadConn)
			req.Body = nil
			// if the write failed, we try another connection from
			// the pool, until the write on a new connection fails.
			// failed writes to a pooled connection are normal when
			// the connection has been closed in the meantime.
			if err == nil {
				h1UploadConn.UnreadedResponsesCount++
				break
			} else if newConnection {
				return err
			} else {
				h1UploadConn.Close()
			}
		}

		c.uploadRawPool.Put(uploadConn)
	}

	return nil
}

func (c *DefaultDialerClient) preparePacketRequest(req *http.Request, sessionId string, seqStr string, payload buf.MultiBuffer) bool {
	dataPlacement := c.transportConfig.GetNormalizedUplinkDataPlacement()
	if dataPlacement != PlacementBody && dataPlacement != PlacementAuto {
		c.transportConfig.FillPacketRequest(req, sessionId, seqStr, payload)
		return false
	}

	req.Header = c.transportConfig.GetRequestHeader()
	req.ContentLength = int64(payload.Len())
	c.transportConfig.applyPacketRequestControls(req, sessionId, seqStr)
	return true
}

type packetPayload struct {
	mu      sync.Mutex
	buffers buf.MultiBuffer
	refs    int
}

func (p *packetPayload) open() (io.ReadCloser, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.refs == 0 {
		return nil, io.ErrClosedPipe
	}
	p.refs++
	return &replayMultiBufferBody{payload: p.buffers, owner: p}, nil
}

func (p *packetPayload) release() {
	p.mu.Lock()
	p.refs--
	last := p.refs == 0
	p.mu.Unlock()
	if last {
		buf.ReleaseMulti(p.buffers)
	}
}

type replayMultiBufferBody struct {
	mu      sync.Mutex // Close may race Read on a cancelled request.
	payload buf.MultiBuffer
	owner   *packetPayload // nil for synchronous HTTP/1 writes
	offset  int32
}

func (b *replayMultiBufferBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for len(b.payload) != 0 && n < len(p) {
		data := b.payload[0].BytesFrom(b.offset)
		copied := copy(p[n:], data)
		n += copied
		if copied < len(data) {
			b.offset += int32(copied)
			break
		}
		b.payload = b.payload[1:]
		b.offset = 0
	}
	if n == 0 && len(p) != 0 {
		return 0, io.EOF
	}
	return n, nil
}

func (b *replayMultiBufferBody) Close() error {
	b.mu.Lock()
	owner := b.owner
	b.owner = nil
	b.payload = nil
	b.mu.Unlock()
	if owner != nil {
		owner.release()
	}
	return nil
}

func (c *DefaultDialerClient) Close() error {
	if c.cancel != nil {
		c.cancel()
	}
	c.client.CloseIdleConnections()
	transport := c.client.Transport
	if h3Transport, ok := transport.(*http3.Transport); ok {
		h3Transport.Close()
	}
	return nil
}

type WaitReadCloser struct {
	wait   *done.Instance
	cancel context.CancelFunc
	reader atomic.Pointer[io.ReadCloser]
}

func (w *WaitReadCloser) Set(rc io.ReadCloser) {
	w.reader.Store(&rc)
	if w.wait.Done() {
		if p := w.reader.Swap(nil); p != nil {
			(*p).Close()
		}
	}
	w.wait.Close()
}

func (w *WaitReadCloser) Read(b []byte) (int, error) {
	rc := w.reader.Load()
	if rc == nil {
		<-w.wait.Wait()
		if rc = w.reader.Load(); rc == nil {
			return 0, io.ErrClosedPipe
		}
	}
	return (*rc).Read(b)
}

func (w *WaitReadCloser) Close() error {
	w.wait.Close()
	if w.cancel != nil {
		w.cancel()
	}
	if p := w.reader.Swap(nil); p != nil {
		return (*p).Close()
	}
	return nil
}
