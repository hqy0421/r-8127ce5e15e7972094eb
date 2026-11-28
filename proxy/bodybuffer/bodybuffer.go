// Package bodybuffer provides bounded in-memory buffering of request bodies.
//
// The non-streaming proxy has to keep the full request body around so that
// retries can replay the exact same bytes. Buffers are therefore bounded in
// two ways:
//
//   - a per-request limit, derived from the route configuration, caps how many
//     bytes a single request body may occupy;
//   - a proxy-wide weighted semaphore caps the total number of bytes held by
//     all concurrently buffered requests, so resident memory has a hard upper
//     bound regardless of concurrency.
//
// Every acquired byte is released exactly once when the buffer is closed,
// including on read errors, timeouts and client cancellations.
package bodybuffer

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"

	"golang.org/x/sync/semaphore"
)

var (
	// ErrBodyTooLarge is returned when a request body exceeds the per-request
	// (route) body size limit.
	ErrBodyTooLarge = errors.New("request body too large")
	// ErrMemoryLimitExceeded is returned when the proxy-wide memory budget is
	// exhausted and no more body bytes can be buffered right now.
	ErrMemoryLimitExceeded = errors.New("request body memory limit exceeded")
)

// readChunkSize is how many bytes are pulled from the request body per Read.
const readChunkSize = 32 << 10 // 32KiB

// maxPooledBufferSize avoids retaining a few oversized buffers in the sync.Pool
// while still recycling buffers of the common size range.
const maxPooledBufferSize = 1 << 20 // 1MiB

var bufPool = sync.Pool{
	New: func() any {
		return new(bytes.Buffer)
	},
}

// Pool owns the proxy-wide memory budget shared by all buffered requests.
// A zero or negative memoryLimit means the budget is unbounded.
type Pool struct {
	memoryLimit int64
	sem         *semaphore.Weighted
}

// NewPool creates a Pool with the given proxy-wide memory budget in bytes.
func NewPool(memoryLimit int64) *Pool {
	p := &Pool{memoryLimit: memoryLimit}
	if memoryLimit > 0 {
		p.sem = semaphore.NewWeighted(memoryLimit)
	}
	return p
}

// MemoryLimit returns the configured proxy-wide memory budget in bytes; a
// non-positive value means the budget is unbounded.
func (p *Pool) MemoryLimit() int64 {
	return p.memoryLimit
}

// Buffer is a bounded, replayable in-memory copy of a request body. It is safe
// for a single goroutine to fill it (ReadFrom) and, once ReadFrom has
// returned, for any number of readers (Reader / Bytes) while the buffer stays
// open. Close is idempotent and must be called once by the owner; after
// ReadFrom returns an error the buffer has already closed itself.
type Buffer struct {
	pool    *Pool
	buf     *bytes.Buffer
	limit   int64
	permits int64
	closed  bool
}

// acquire reserves n bytes from the proxy-wide memory budget. Admission is
// non-blocking: when the budget is fully committed it returns
// ErrMemoryLimitExceeded so the request fails fast instead of queueing.
func (p *Pool) acquire(n int64) error {
	if n <= 0 || p.sem == nil {
		return nil
	}
	if !p.sem.TryAcquire(n) {
		return ErrMemoryLimitExceeded
	}
	return nil
}

func (p *Pool) release(n int64) {
	if n <= 0 || p.sem == nil {
		return
	}
	p.sem.Release(n)
}

// NewBuffer creates an empty buffer bound to the given per-request limit.
// A non-positive limit means the per-request limit is disabled; the proxy-wide
// memory budget still applies.
func (p *Pool) NewBuffer(limit int64) *Buffer {
	return &Buffer{
		pool:  p,
		buf:   bufPool.Get().(*bytes.Buffer),
		limit: limit,
	}
}

// overLimit reports whether size is beyond the per-request limit.
func (b *Buffer) overLimit(size int64) bool {
	return b.limit > 0 && size > b.limit
}

// grow reserves additional budget so that at least want bytes are permitted.
func (b *Buffer) grow(want int64) error {
	if want <= b.permits {
		return nil
	}
	add := want - b.permits
	if err := b.pool.acquire(add); err != nil {
		return err
	}
	b.permits += add
	return nil
}

// ReadFrom drains src into the buffer until EOF.
//
// When contentLength is non-negative (the client sent a Content-Length), the
// full size is validated against the route limit and reserved from the memory
// budget before any byte is read. A negative contentLength covers chunked
// requests without Content-Length: bytes are validated incrementally while
// reading, so an oversized upload is still rejected before forwarding.
//
// The number of bytes actually received is returned. On error every reserved
// budget byte is released and the underlying storage is recycled, so callers
// must not use the buffer after a non-nil error.
func (b *Buffer) ReadFrom(ctx context.Context, src io.Reader, contentLength int64) (int64, error) {
	if contentLength >= 0 {
		if b.overLimit(contentLength) {
			b.close()
			return 0, ErrBodyTooLarge
		}
		if err := b.grow(contentLength); err != nil {
			b.close()
			return 0, err
		}
	}

	tmp := make([]byte, readChunkSize)
	for {
		// Client-side cancellation (the original request context) is honored
		// before the next read. Endpoint processing timeouts deliberately do
		// not live in this context: a slow upload must not be aborted here as a
		// client disconnect, and backend attempt timeouts are enforced by the
		// transport during RoundTrip instead.
		if err := ctx.Err(); err != nil {
			b.close()
			return b.length(), err
		}
		n, readErr := src.Read(tmp)
		if n > 0 {
			newSize := int64(b.buf.Len()) + int64(n)
			if b.overLimit(newSize) {
				b.close()
				return newSize, ErrBodyTooLarge
			}
			if err := b.grow(newSize); err != nil {
				b.close()
				return newSize, err
			}
			b.buf.Write(tmp[:n])
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			b.close()
			return b.length(), readErr
		}
	}
	// A Content-Length body may arrive short of the upfront reservation;
	// return the unused budget so it stays available to other requests.
	b.shrinkTo(b.length())
	return b.length(), nil
}

// length returns the buffered size without touching a recycled buffer.
func (b *Buffer) length() int64 {
	if b.buf == nil {
		return 0
	}
	return int64(b.buf.Len())
}

// shrinkTo releases reserved budget beyond the number of bytes actually held.
func (b *Buffer) shrinkTo(size int64) {
	if b.permits <= size {
		return
	}
	excess := b.permits - size
	b.pool.release(excess)
	b.permits = size
}

// Len returns the number of buffered body bytes.
func (b *Buffer) Len() int64 {
	return b.length()
}

// Bytes returns the buffered content. The returned slice is only valid until
// Close is called and must not be modified.
func (b *Buffer) Bytes() []byte {
	if b.buf == nil {
		return nil
	}
	return b.buf.Bytes()
}

// Reader returns a fresh reader over the buffered content, allowing the same
// bytes to be replayed for every retry attempt.
func (b *Buffer) Reader() *bytes.Reader {
	return bytes.NewReader(b.Bytes())
}

// GetBody implements http.Request.GetBody.
func (b *Buffer) GetBody() (io.ReadCloser, error) {
	return io.NopCloser(b.Reader()), nil
}

// close releases the reserved budget and recycles storage. It is idempotent.
func (b *Buffer) close() {
	if b.closed {
		return
	}
	b.closed = true
	b.pool.release(b.permits)
	b.permits = 0
	if b.buf != nil {
		if b.buf.Cap() <= maxPooledBufferSize {
			b.buf.Reset()
			bufPool.Put(b.buf)
		}
		b.buf = nil
	}
}

// Close releases the buffered body's memory budget and storage. It is safe to
// call more than once.
func (b *Buffer) Close() error {
	b.close()
	return nil
}
