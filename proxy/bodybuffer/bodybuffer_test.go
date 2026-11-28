package bodybuffer

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBufferReplay(t *testing.T) {
	pool := NewPool(0) // unbounded budget
	buf := pool.NewBuffer(0)
	payload := []byte("replay-these-bytes")

	n, err := buf.ReadFrom(context.Background(), bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		t.Fatalf("ReadFrom: unexpected error: %v", err)
	}
	if n != int64(len(payload)) {
		t.Fatalf("ReadFrom: got %d bytes, want %d", n, len(payload))
	}
	if !bytes.Equal(buf.Bytes(), payload) {
		t.Fatalf("buffered content = %q, want %q", buf.Bytes(), payload)
	}
	// Every retry attempt must replay the exact same bytes.
	for i := 0; i < 3; i++ {
		got, err := io.ReadAll(buf.Reader())
		if err != nil {
			t.Fatalf("attempt %d: %v", i, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("attempt %d: got %q, want %q", i, got, payload)
		}
	}
	// GetBody mirrors the standard library hook used on retries/redirects.
	rc, err := buf.GetBody()
	if err != nil {
		t.Fatalf("GetBody: %v", err)
	}
	got, _ := io.ReadAll(rc)
	if !bytes.Equal(got, payload) {
		t.Fatalf("GetBody: got %q, want %q", got, payload)
	}
	if err := buf.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Close is idempotent.
	if err := buf.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestRouteLimitRejectsContentLengthUpfront(t *testing.T) {
	pool := NewPool(0)
	buf := pool.NewBuffer(10)
	// The limit is enforced before any byte is consumed from the source.
	src := &trackingReader{data: bytes.Repeat([]byte("a"), 11)}
	n, err := buf.ReadFrom(context.Background(), src, 11)
	if !errors.Is(err, ErrBodyTooLarge) {
		t.Fatalf("got %v, want ErrBodyTooLarge", err)
	}
	if n != 0 || src.reads != 0 {
		t.Fatalf("expected no bytes read, got n=%d reads=%d", n, src.reads)
	}
	buf.Close()
}

func TestRouteLimitRejectsChunkedBodyWhileReading(t *testing.T) {
	pool := NewPool(0)
	buf := pool.NewBuffer(10)
	// No Content-Length: simulates a chunked upload. Oversize is detected from
	// the bytes actually received.
	src := bytes.NewReader(bytes.Repeat([]byte("z"), 25))
	n, err := buf.ReadFrom(context.Background(), src, -1)
	if !errors.Is(err, ErrBodyTooLarge) {
		t.Fatalf("got %v, want ErrBodyTooLarge", err)
	}
	if n <= 10 {
		t.Fatalf("expected some bytes to be counted before rejection, got %d", n)
	}
	buf.Close()
}

func TestRouteLimitBoundaryAccepted(t *testing.T) {
	pool := NewPool(0)
	buf := pool.NewBuffer(10)
	payload := bytes.Repeat([]byte("b"), 10)
	n, err := buf.ReadFrom(context.Background(), bytes.NewReader(payload), -1)
	if err != nil {
		t.Fatalf("body equal to limit should be accepted, got %v", err)
	}
	if n != 10 {
		t.Fatalf("got %d, want 10", n)
	}
	buf.Close()
}

func TestMemoryBudgetCapsConcurrentBuffers(t *testing.T) {
	pool := NewPool(100)
	first := pool.NewBuffer(0)
	if _, err := first.ReadFrom(context.Background(), bytes.NewReader(make([]byte, 80)), 80); err != nil {
		t.Fatalf("first buffer: %v", err)
	}
	// A second buffer cannot fit into the remaining 20-byte budget.
	second := pool.NewBuffer(0)
	_, err := second.ReadFrom(context.Background(), bytes.NewReader(make([]byte, 21)), 21)
	if !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("got %v, want ErrMemoryLimitExceeded", err)
	}
	second.Close()
	// The remaining budget is still usable.
	third := pool.NewBuffer(0)
	if _, err := third.ReadFrom(context.Background(), bytes.NewReader(make([]byte, 20)), 20); err != nil {
		t.Fatalf("third buffer should fit, got %v", err)
	}
	// Releasing the first buffer returns the whole budget to the pool.
	first.Close()
	// third still holds 20, so only 80 of 100 is available right now.
	blocked := pool.NewBuffer(0)
	if _, err := blocked.ReadFrom(context.Background(), bytes.NewReader(make([]byte, 81)), 81); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("got %v, want ErrMemoryLimitExceeded", err)
	}
	blocked.Close()
	third.Close()
	// With every prior buffer closed, the full budget is available again.
	fourth := pool.NewBuffer(0)
	if _, err := fourth.ReadFrom(context.Background(), bytes.NewReader(make([]byte, 100)), 100); err != nil {
		t.Fatalf("after release full budget should be available, got %v", err)
	}
	fourth.Close()
}

func TestMemoryBudgetChunkedReleasesAfterRejection(t *testing.T) {
	pool := NewPool(50)
	// Chunked body exceeding both the route limit and then, on retry, the
	// memory budget; every rejection must release what it reserved.
	for i := 0; i < 5; i++ {
		buf := pool.NewBuffer(30)
		_, err := buf.ReadFrom(context.Background(), bytes.NewReader(bytes.Repeat([]byte("q"), 40)), -1)
		if !errors.Is(err, ErrBodyTooLarge) {
			t.Fatalf("iteration %d: got %v, want ErrBodyTooLarge", i, err)
		}
		buf.Close()
	}
	// Budget is fully available again: a buffer at the cap succeeds.
	buf := pool.NewBuffer(0)
	if _, err := buf.ReadFrom(context.Background(), bytes.NewReader(make([]byte, 50)), 50); err != nil {
		t.Fatalf("budget should be fully released, got %v", err)
	}
	buf.Close()
}

func TestReadErrorReleasesResources(t *testing.T) {
	pool := NewPool(100)
	wantErr := errors.New("connection reset by peer")
	buf := pool.NewBuffer(0)
	src := &errorAfterReader{failAfter: 5, err: wantErr}
	_, err := buf.ReadFrom(context.Background(), src, -1)
	if !errors.Is(err, wantErr) {
		t.Fatalf("got %v, want %v", err, wantErr)
	}
	buf.Close()
	// Full budget restored after a read failure.
	other := pool.NewBuffer(0)
	if _, err := other.ReadFrom(context.Background(), bytes.NewReader(make([]byte, 100)), 100); err != nil {
		t.Fatalf("budget should be released after read error, got %v", err)
	}
	other.Close()
}

func TestContextCanceledWhileBuffering(t *testing.T) {
	pool := NewPool(100)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	buf := pool.NewBuffer(0)
	// Known length: the upfront reservation itself must respect the context.
	_, err := buf.ReadFrom(ctx, bytes.NewReader(make([]byte, 10)), 10)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	buf.Close()
	other := pool.NewBuffer(0)
	if _, err := other.ReadFrom(context.Background(), bytes.NewReader(make([]byte, 100)), 100); err != nil {
		t.Fatalf("budget should be released after cancellation, got %v", err)
	}
	other.Close()
}

func TestEmptyBody(t *testing.T) {
	pool := NewPool(10)
	buf := pool.NewBuffer(5)
	n, err := buf.ReadFrom(context.Background(), strings.NewReader(""), 0)
	if err != nil {
		t.Fatalf("empty body: %v", err)
	}
	if n != 0 || buf.Len() != 0 {
		t.Fatalf("expected empty buffer, got n=%d len=%d", n, buf.Len())
	}
	// No budget consumed: a second buffer can still take the whole budget.
	other := pool.NewBuffer(0)
	if _, err := other.ReadFrom(context.Background(), bytes.NewReader(make([]byte, 10)), 10); err != nil {
		t.Fatalf("empty body must not consume budget, got %v", err)
	}
	buf.Close()
	other.Close()
}

func TestDisabledPerRequestLimitStillBoundedByBudget(t *testing.T) {
	pool := NewPool(20)
	buf := pool.NewBuffer(0) // per-request limit disabled
	_, err := buf.ReadFrom(context.Background(), bytes.NewReader(make([]byte, 21)), 21)
	if !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("got %v, want ErrMemoryLimitExceeded", err)
	}
	buf.Close()
}

func TestConcurrentBuffersRespectGlobalBudget(t *testing.T) {
	const (
		budget  int64 = 1000
		workers       = 64
		each    int64 = 25
	)
	pool := NewPool(budget)
	start := make(chan struct{})
	release := make(chan struct{})
	var (
		wg        sync.WaitGroup
		rejected  int64
		succeeded int64
	)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			<-start // every worker buffers at the same instant
			buf := pool.NewBuffer(0)
			_, err := buf.ReadFrom(context.Background(), bytes.NewReader(make([]byte, each)), each)
			if err != nil {
				if !errors.Is(err, ErrMemoryLimitExceeded) {
					t.Errorf("unexpected error: %v", err)
				}
				atomic.AddInt64(&rejected, 1)
				buf.Close()
				return
			}
			atomic.AddInt64(&succeeded, 1)
			// Hold the reservation until the main goroutine releases everyone,
			// guaranteeing the successful buffers overlap in time.
			<-release
			buf.Close()
		}()
	}
	close(start)
	// Wait until the budget is fully committed by the successful workers.
	deadline := time.Now().Add(2 * time.Second)
	for atomic.LoadInt64(&succeeded) < budget/each && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := atomic.LoadInt64(&succeeded); got > budget/each {
		t.Fatalf("resident buffers hold %d bytes, hard cap is %d", got*each, budget)
	}
	if atomic.LoadInt64(&rejected) == 0 {
		t.Fatalf("a %d-byte budget must reject some of %d concurrent %d-byte uploads", budget, workers, each)
	}
	close(release)
	wg.Wait()

	if atomic.LoadInt64(&succeeded)+atomic.LoadInt64(&rejected) != workers {
		t.Fatalf("accounting mismatch")
	}
	// After everything closes the full budget is available again.
	buf := pool.NewBuffer(0)
	if _, err := buf.ReadFrom(context.Background(), bytes.NewReader(make([]byte, budget)), budget); err != nil {
		t.Fatalf("budget leaked across concurrent run: %v", err)
	}
	buf.Close()
}

func TestConcurrentChunkedBuffersNoPermitLeak(t *testing.T) {
	// Mix of accepted and over-limit chunked uploads hammering the same pool;
	// the budget must return to its full size when all buffers are closed.
	const (
		budget  int64 = 300
		workers       = 50
	)
	pool := NewPool(budget)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(i int) {
			defer wg.Done()
			size := 20 + i*3
			buf := pool.NewBuffer(200) // route limit rejects the largest ones
			_, _ = buf.ReadFrom(context.Background(), bytes.NewReader(make([]byte, size)), -1)
			buf.Close()
		}(i)
	}
	wg.Wait()

	buf := pool.NewBuffer(0)
	if _, err := buf.ReadFrom(context.Background(), bytes.NewReader(make([]byte, budget)), budget); err != nil {
		t.Fatalf("permit leak: full budget unavailable after concurrent run: %v", err)
	}
	buf.Close()
}

type trackingReader struct {
	data  []byte
	reads int
}

func (r *trackingReader) Read(p []byte) (int, error) {
	r.reads++
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

type errorAfterReader struct {
	failAfter int
	err       error
	read      int
}

func (r *errorAfterReader) Read(p []byte) (int, error) {
	if r.read >= r.failAfter {
		return 0, r.err
	}
	n := len(p)
	if r.read+n > r.failAfter {
		n = r.failAfter - r.read
	}
	for i := 0; i < n; i++ {
		p[i] = 'x'
	}
	r.read += n
	return n, nil
}
