package proxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	config "github.com/go-kratos/gateway/api/gateway/config/v1"
	"github.com/go-kratos/gateway/client"
	"github.com/go-kratos/gateway/middleware"
	"google.golang.org/protobuf/types/known/durationpb"
)

func durationp(d time.Duration) *durationpb.Duration {
	return durationpb.New(d)
}

// failingReader returns err after serving failAfter bytes, simulating a client
// disconnect or a transport read failure mid-upload.
type failingReader struct {
	data      []byte
	offset    int
	failAfter int
	err       error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if r.offset >= r.failAfter {
		return 0, r.err
	}
	n := copy(p, r.data[r.offset:])
	if r.offset+n > r.failAfter {
		n = r.failAfter - r.offset
	}
	r.offset += n
	return n, nil
}

// newTestProxy builds a proxy whose single endpoint forwards to roundTrip and
// records the body bytes seen on every attempt.
func newTestProxy(t *testing.T, ep *config.Endpoint, roundTrip func(*http.Request) (*http.Response, error), opts ...Option) (*Proxy, *[]string) {
	t.Helper()
	var (
		mu        sync.Mutex
		forwarded []string
	)
	clientFactory := func(*client.BuildContext, *config.Endpoint) (client.Client, error) {
		return RoundTripperCloserFunc(func(req *http.Request) (*http.Response, error) {
			b, err := io.ReadAll(req.Body)
			if err != nil {
				return nil, err
			}
			mu.Lock()
			forwarded = append(forwarded, string(b))
			mu.Unlock()
			return roundTrip(req)
		}), nil
	}
	middlewareFactory := func(c *config.Middleware) (middleware.MiddlewareV2, error) {
		return middleware.Middleware(func(next http.RoundTripper) http.RoundTripper {
			return next
		}), nil
	}
	p, err := New(clientFactory, middlewareFactory, opts...)
	if err != nil {
		t.Fatal(err)
	}
	gw := &config.Gateway{Name: "test", Endpoints: []*config.Endpoint{ep}}
	if err := p.Update(client.NewBuildContext(gw), gw); err != nil {
		t.Fatal(err)
	}
	return p, &forwarded
}

func okResponse() *http.Response {
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(""))}
}

func TestBufferedBodyForwardedAndReplayed(t *testing.T) {
	ep := &config.Endpoint{
		Protocol: config.Protocol_HTTP,
		Path:     "/upload",
		Method:   http.MethodPost,
		Retry: &config.Retry{
			Attempts: 3,
			Conditions: []*config.Condition{{
				Condition: &config.Condition_ByStatusCode{ByStatusCode: "500-504"},
			}},
		},
	}
	attempt := 0
	p, forwarded := newTestProxy(t, ep, func(*http.Request) (*http.Response, error) {
		attempt++
		if attempt == 1 {
			return &http.Response{StatusCode: http.StatusInternalServerError, Body: nopBody}, nil
		}
		return okResponse(), nil
	}, WithMaxRequestBodySize(1<<20), WithMaxBufferedMemory(4<<20))

	payload := []byte("chunked-upload-payload")
	r := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(payload))
	// ContentLength is set by httptest.NewRequest for *bytes.Reader; exercise
	// the chunked (no Content-Length) path explicitly as well.
	r.ContentLength = -1
	w := newResponseWriter()
	p.ServeHTTP(w, r)

	if w.statusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.statusCode)
	}
	if len(*forwarded) != 2 {
		t.Fatalf("attempts = %d, want 2", len(*forwarded))
	}
	for i, got := range *forwarded {
		if got != string(payload) {
			t.Fatalf("attempt %d replayed %q, want %q", i+1, got, payload)
		}
	}
}

func TestRouteLimitRejectsOversizedContentLength(t *testing.T) {
	ep := &config.Endpoint{
		Protocol:           config.Protocol_HTTP,
		Path:               "/upload",
		Method:             http.MethodPost,
		MaxRequestBodySize: 10,
	}
	p, forwarded := newTestProxy(t, ep, func(*http.Request) (*http.Response, error) {
		return okResponse(), nil
	}, WithMaxBufferedMemory(1<<20))

	r := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(make([]byte, 11)))
	w := newResponseWriter()
	p.ServeHTTP(w, r)

	if w.statusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", w.statusCode)
	}
	if !strings.Contains(w.body.String(), "413") {
		t.Fatalf("body = %q, want explicit 413 response", w.body.String())
	}
	if len(*forwarded) != 0 {
		t.Fatalf("oversized request must not be forwarded, got %d attempts", len(*forwarded))
	}
}

func TestRouteLimitRejectsOversizedChunkedUpload(t *testing.T) {
	// No Content-Length at all: the limit must be enforced from the bytes
	// actually received, while the backend stays untouched.
	ep := &config.Endpoint{
		Protocol:           config.Protocol_HTTP,
		Path:               "/upload",
		Method:             http.MethodPost,
		MaxRequestBodySize: 10,
	}
	p, forwarded := newTestProxy(t, ep, func(*http.Request) (*http.Response, error) {
		return okResponse(), nil
	}, WithMaxBufferedMemory(1<<20))

	r := httptest.NewRequest(http.MethodPost, "/upload", strings.NewReader(strings.Repeat("x", 100)))
	r.ContentLength = -1
	r.TransferEncoding = []string{"chunked"}
	w := newResponseWriter()
	p.ServeHTTP(w, r)

	if w.statusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", w.statusCode)
	}
	if len(*forwarded) != 0 {
		t.Fatalf("oversized chunked request must not be forwarded, got %d attempts", len(*forwarded))
	}
}

func TestDefaultBodyLimitAppliesWhenRouteOmitsLimit(t *testing.T) {
	ep := &config.Endpoint{Protocol: config.Protocol_HTTP, Path: "/upload", Method: http.MethodPost}
	p, _ := newTestProxy(t, ep, func(*http.Request) (*http.Response, error) {
		return okResponse(), nil
	}, WithMaxRequestBodySize(8), WithMaxBufferedMemory(1<<20))

	r := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(make([]byte, 9)))
	w := newResponseWriter()
	p.ServeHTTP(w, r)
	if w.statusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413 from proxy default limit", w.statusCode)
	}
}

func TestMemoryBudgetExhaustionReturns503AndReleasesAfter(t *testing.T) {
	ep := &config.Endpoint{Protocol: config.Protocol_HTTP, Path: "/upload", Method: http.MethodPost}
	p, _ := newTestProxy(t, ep, func(*http.Request) (*http.Response, error) {
		return okResponse(), nil
	}, WithMaxRequestBodySize(0), WithMaxBufferedMemory(100))

	// 101 bytes cannot fit the 100-byte proxy-wide budget.
	r := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(make([]byte, 101)))
	w := newResponseWriter()
	p.ServeHTTP(w, r)
	if w.statusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", w.statusCode)
	}

	// The rejected request released its reservation: the full budget is usable.
	r2 := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(make([]byte, 100)))
	w2 := newResponseWriter()
	p.ServeHTTP(w2, r2)
	if w2.statusCode != http.StatusOK {
		t.Fatalf("status after release = %d, want 200", w2.statusCode)
	}
}

func TestReadErrorReleasesBufferAndReportsFailure(t *testing.T) {
	ep := &config.Endpoint{
		Protocol: config.Protocol_HTTP,
		Path:     "/upload",
		Method:   http.MethodPost,
		Timeout:  durationp(time.Hour),
	}
	p, _ := newTestProxy(t, ep, func(*http.Request) (*http.Response, error) {
		return okResponse(), nil
	}, WithMaxRequestBodySize(0), WithMaxBufferedMemory(50))

	// Use a transport-style error message. The literal "client disconnected"
	// is mapped to 499 by writeError, so it must not be used when asserting 502.
	readErr := errors.New("unexpected EOF reading request body")
	src := &failingReader{data: make([]byte, 40), failAfter: 10, err: readErr}
	r := httptest.NewRequest(http.MethodPost, "/upload", src).WithContext(context.Background())
	r.ContentLength = -1
	w := newResponseWriter()
	p.ServeHTTP(w, r)
	if w.statusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", w.statusCode)
	}

	// Memory must have been released on the read error: full budget available.
	r2 := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(make([]byte, 50)))
	w2 := newResponseWriter()
	p.ServeHTTP(w2, r2)
	if w2.statusCode != http.StatusOK {
		t.Fatalf("status after read error = %d, want 200 (buffer not released?)", w2.statusCode)
	}
}

func TestContextCancellationWhileBuffering(t *testing.T) {
	ep := &config.Endpoint{Protocol: config.Protocol_HTTP, Path: "/upload", Method: http.MethodPost}
	p, _ := newTestProxy(t, ep, func(*http.Request) (*http.Response, error) {
		return okResponse(), nil
	}, WithMaxRequestBodySize(0), WithMaxBufferedMemory(50))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(make([]byte, 20))).WithContext(ctx)
	w := newResponseWriter()
	p.ServeHTTP(w, r)
	if w.statusCode != 499 {
		t.Fatalf("status = %d, want 499 for canceled context", w.statusCode)
	}

	// Budget released: a fresh request still gets the full allowance.
	r2 := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(make([]byte, 50)))
	w2 := newResponseWriter()
	p.ServeHTTP(w2, r2)
	if w2.statusCode != http.StatusOK {
		t.Fatalf("status after cancellation = %d, want 200", w2.statusCode)
	}
}

func TestStreamEndpointBypassesBodyBuffering(t *testing.T) {
	// Stream routes keep the original pass-through semantics: even a body far
	// beyond the configured route limit reaches the backend untouched.
	ep := &config.Endpoint{
		Protocol:           config.Protocol_HTTP,
		Path:               "/stream",
		Method:             http.MethodPost,
		Stream:             true,
		MaxRequestBodySize: 10,
	}
	p, forwarded := newTestProxy(t, ep, func(*http.Request) (*http.Response, error) {
		return okResponse(), nil
	}, WithMaxBufferedMemory(50))

	payload := strings.Repeat("s", 200)
	r := httptest.NewRequest(http.MethodPost, "/stream", strings.NewReader(payload))
	w := newResponseWriter()
	p.ServeHTTP(w, r)

	if w.statusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.statusCode)
	}
	if len(*forwarded) != 1 || (*forwarded)[0] != payload {
		t.Fatalf("stream body not passed through unchanged: %+v", *forwarded)
	}
}

func TestGRPCOversizedBodyUsesGrpcStatus(t *testing.T) {
	ep := &config.Endpoint{
		Protocol:           config.Protocol_GRPC,
		Path:               "/grpc",
		Method:             http.MethodPost,
		MaxRequestBodySize: 5,
	}
	p, _ := newTestProxy(t, ep, func(*http.Request) (*http.Response, error) {
		return okResponse(), nil
	}, WithMaxBufferedMemory(1<<20))

	r := httptest.NewRequest(http.MethodPost, "/grpc", bytes.NewReader(make([]byte, 6)))
	w := newResponseWriter()
	p.ServeHTTP(w, r)
	if w.statusCode != http.StatusOK {
		t.Fatalf("gRPC always answers HTTP 200, got %d", w.statusCode)
	}
	if got := w.header.Get("Grpc-Status"); got == "" || got == "0" {
		t.Fatalf("Grpc-Status = %q, want a non-OK gRPC code", got)
	}
}

func TestRouteBodyLimitResolution(t *testing.T) {
	cases := []struct {
		name     string
		route    int64
		def      int64
		expected int64
	}{
		{"route value wins", 123, 456, 123},
		{"zero falls back to default", 0, 456, 456},
		{"negative disables per-request limit", -1, 456, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := New(nil, nil, WithMaxRequestBodySize(tc.def))
			if err != nil {
				t.Fatal(err)
			}
			got := p.routeBodyLimit(&config.Endpoint{MaxRequestBodySize: tc.route})
			if got != tc.expected {
				t.Fatalf("got %d, want %d", got, tc.expected)
			}
		})
	}
}

func TestRequestBodyReadDeadlineReleasesResources(t *testing.T) {
	ep := &config.Endpoint{Protocol: config.Protocol_HTTP, Path: "/upload", Method: http.MethodPost}
	p, _ := newTestProxy(t, ep, func(*http.Request) (*http.Response, error) {
		return okResponse(), nil
	}, WithMaxRequestBodySize(0), WithMaxBufferedMemory(50))

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	// Blocking reader only unblocks when the context deadline fires.
	r := httptest.NewRequest(http.MethodPost, "/upload", &blockingReader{ctx: ctx})
	r = r.WithContext(ctx)
	w := newResponseWriter()
	p.ServeHTTP(w, r)
	if w.statusCode != 504 && w.statusCode != 499 {
		t.Fatalf("status = %d, want 504/499 for deadline", w.statusCode)
	}

	r2 := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(make([]byte, 50)))
	w2 := newResponseWriter()
	p.ServeHTTP(w2, r2)
	if w2.statusCode != http.StatusOK {
		t.Fatalf("status after deadline = %d, want 200 (buffer not released?)", w2.statusCode)
	}
}

type blockingReader struct {
	ctx context.Context
}

func (b *blockingReader) Read(p []byte) (int, error) {
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}
