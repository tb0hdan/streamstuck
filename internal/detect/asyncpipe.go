package detect

import (
	"io"
	"sync"
	"sync/atomic"
)

// asyncPipe decouples the monitor's read loop from a consumer that may block,
// such as a subprocess whose stdin buffer is full.
//
// Writes are copied into a bounded queue and drained by a background
// goroutine. When the queue is full the incoming chunk is dropped rather than
// blocking the caller: a detector that stalls the read loop would cause the
// very disconnect it exists to detect. Decoders resynchronize at the next
// frame header, so a dropped chunk costs a moment of analysis, not the session.
type asyncPipe struct {
	ch      chan []byte
	w       io.WriteCloser
	dropped atomic.Uint64
	written atomic.Uint64

	closeOnce sync.Once
	done      chan struct{}
	// onError is called at most once, from the drain goroutine, if the
	// underlying writer fails.
	onError func(error)
}

func newAsyncPipe(w io.WriteCloser, depth int, onError func(error)) *asyncPipe {
	if depth < 1 {
		depth = 1
	}
	p := &asyncPipe{
		ch:      make(chan []byte, depth),
		w:       w,
		done:    make(chan struct{}),
		onError: onError,
	}
	go p.drain()
	return p
}

func (p *asyncPipe) drain() {
	defer close(p.done)
	broken := false
	for chunk := range p.ch {
		if broken {
			// Keep draining so Write never blocks, but stop
			// touching a writer we know is dead.
			continue
		}
		if _, err := p.w.Write(chunk); err != nil {
			broken = true
			if p.onError != nil {
				p.onError(err)
			}
			continue
		}
		p.written.Add(uint64(len(chunk)))
	}
}

// Write queues a copy of b, dropping it if the queue is full.
func (p *asyncPipe) Write(b []byte) (int, error) {
	chunk := make([]byte, len(b))
	copy(chunk, b)
	select {
	case p.ch <- chunk:
	default:
		p.dropped.Add(uint64(len(b)))
	}
	return len(b), nil
}

// Dropped reports bytes discarded because the consumer could not keep up.
func (p *asyncPipe) Dropped() uint64 { return p.dropped.Load() }

// Written reports bytes successfully handed to the consumer.
func (p *asyncPipe) Written() uint64 { return p.written.Load() }

// Close stops the drain goroutine and closes the underlying writer.
func (p *asyncPipe) Close() error {
	var err error
	p.closeOnce.Do(func() {
		close(p.ch)
		<-p.done
		err = p.w.Close()
	})
	return err
}
