package splithttp

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/pipe"
)

// Drain request bodies with the HTTP/2 default frame size, without TLS or networking.
type packetSink struct{ scratch [16384]byte }

func (s *packetSink) RoundTrip(req *http.Request) (*http.Response, error) {
	defer req.Body.Close()
	n, err := io.CopyBuffer(struct{ io.Writer }{io.Discard}, struct{ io.Reader }{req.Body}, s.scratch[:])
	if err != nil {
		return nil, err
	}
	if n != req.ContentLength {
		return nil, io.ErrUnexpectedEOF
	}
	return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
}

func BenchmarkPacketUpload(b *testing.B) {
	for _, size := range []int{4096, 65536, 262144} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			cfg := &Config{Mode: "packet-up"}
			ctx := context.Background()
			client := &DefaultDialerClient{ctx: ctx, transportConfig: cfg, client: &http.Client{Transport: &packetSink{}}}
			r, w := pipe.New(pipe.WithSizeLimit(1 << 20))
			defer w.Close()
			writer := buf.NewWriter(&splitConn{writer: uploadWriter{w, 64 << 10}})
			data := make([]byte, size)
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if err := writer.WriteMultiBuffer(buf.MergeBytes(nil, data)); err != nil {
					b.Fatal(err)
				}
				mb, err := r.ReadMultiBuffer()
				if err != nil {
					b.Fatal(err)
				}
				if err := client.PostPacket(ctx, "https://example.com/", "session", "42", mb); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
