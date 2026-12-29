package splithttp

import (
	"bytes"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/pipe"
)

type retryTransport struct {
	t           *testing.T
	outstanding io.ReadCloser
}

func (r *retryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// A failed attempt can close the first body before asking for a retry.
	prefix := make([]byte, 4)
	if n, err := req.Body.Read(prefix); n != 4 || err != nil || string(prefix) != "abcd" {
		r.t.Fatal("short frame", n, err)
	}
	req.Body.Close()
	var err error
	r.outstanding, err = req.GetBody()
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
}

func TestPostPacketReplayAfterClose(t *testing.T) {
	var released atomic.Int32
	owned := func(s string) *buf.Buffer { return buf.FromBytesWithRelease([]byte(s), func() { released.Add(1) }) }
	rt := &retryTransport{t: t}
	c := &DefaultDialerClient{ctx: t.Context(), transportConfig: &Config{}, client: &http.Client{Transport: rt}}
	if err := c.PostPacket(t.Context(), "https://example.com/", "session", "0", buf.MultiBuffer{owned("abc"), owned("defgh")}); err != nil {
		t.Fatal(err)
	}
	if released.Load() != 0 {
		t.Fatal("released before retry completed")
	}
	got, err := io.ReadAll(rt.outstanding)
	if err != nil || string(got) != "abcdefgh" {
		t.Fatal(string(got), err)
	}
	rt.outstanding.Close()
	rt.outstanding.Close()
	if released.Load() != 2 {
		t.Fatalf("released %d buffers", released.Load())
	}
}

func TestPacketBatchOwnership(t *testing.T) {
	for _, limit := range []int32{7, buf.Size + 3} {
		var released atomic.Int32
		data := bytes.Repeat([]byte("123456789"), 2*buf.Size/9+1)
		r, w := pipe.New(pipe.WithSizeLimit(0))
		conn := &splitConn{writer: uploadWriter{w, limit}}
		done := make(chan error, 1)
		go func() {
			done <- conn.WriteMultiBuffer(buf.MultiBuffer{buf.FromBytesWithRelease(data, func() { released.Add(1) })})
			w.Close()
		}()
		var got []byte
		for {
			mb, err := r.ReadMultiBuffer()
			if err == io.EOF {
				break
			}
			if err != nil || mb.Len() > limit {
				t.Fatal(mb.Len(), err)
			}
			for _, b := range mb {
				got = append(got, b.Bytes()...)
			}
			buf.ReleaseMulti(mb)
		}
		if err := <-done; err != nil || !bytes.Equal(got, data) || released.Load() != 1 {
			t.Fatalf("limit=%d length=%d released=%d err=%v", limit, len(got), released.Load(), err)
		}
	}
}

func TestPacketBatchWriteFailure(t *testing.T) {
	_, w := pipe.New(pipe.WithSizeLimit(0))
	w.Close()
	var released int
	owned := func() *buf.Buffer { return buf.FromBytesWithRelease([]byte("test"), func() { released++ }) }
	conn := &splitConn{writer: uploadWriter{w, 4}}
	if err := conn.WriteMultiBuffer(buf.MultiBuffer{owned(), owned()}); err == nil || released != 2 {
		t.Fatalf("error=%v released=%d", err, released)
	}
}
