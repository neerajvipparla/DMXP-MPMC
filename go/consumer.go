package dmxp

import (
	"context"
	"sync"
	"time"

	"github.com/neerajvipparla/DMXP-MPMC/go/internal/capi"
)

// The library can't be interrupted, so waits are split into slices this long, to notice
// Close and the end of a context.
const slice = 100 * time.Millisecond

// Most messages fit in this. They are copied out of a shared buffer.
var buffers = sync.Pool{New: func() any { return new([4096]byte) }}

// Consumer receives messages from a channel. Goroutines may share it.
type Consumer struct {
	handle          handle
	c               *capi.Consumer
	disconnectAfter time.Duration

	// Held by the one goroutine that waits in the library. The others wait for it, which
	// takes no OS thread. Whoever gets it looks for a message first, so no wake is lost.
	turn chan struct{}
	// Since when there is no producer, and when we last saw that. Only for the holder of turn.
	aloneSince, aloneSeen time.Time
}

// NewConsumer opens a channel for receiving, creating the region and the channel if needed.
// The channel is a name of 1 to 64 bytes, such as "jobs", or a number from "0" to "255". A
// channel that has a name can't be opened by its number.
func NewConsumer(channel string, opts ...Option) (*Consumer, error) {
	o, err := apply(opts)
	if err != nil {
		return nil, err
	}
	c, err := capi.OpenConsumer(channel, o.Options)
	if err != nil {
		return nil, public(err)
	}
	return &Consumer{
		handle:          newHandle(c.Free),
		c:               c,
		disconnectAfter: o.disconnectAfter,
		turn:            make(chan struct{}, 1),
	}, nil
}

// Receive takes the next message, and waits for ever if there is none, unless the consumer
// was opened with [WithDisconnectAfter].
func (c *Consumer) Receive() (Message, error) {
	return c.ReceiveContext(context.Background())
}

// ReceiveContext is [Consumer.Receive], but stops with ctx.Err() within about 0.1 seconds
// after ctx ends. That never loses a message: a message that was taken is returned.
//
// A context with a deadline is a receive with a time limit, which never fails with
// [ErrDisconnected].
func (c *Consumer) ReceiveContext(ctx context.Context) (Message, error) {
	if err := ctx.Err(); err != nil {
		return Message{}, err
	}
	if m, ok, err := c.receive(0); ok || err != nil {
		return m, err
	}
	start := time.Now()
	select {
	case c.turn <- struct{}{}:
		defer func() { <-c.turn }()
	case <-c.handle.done:
		return Message{}, ErrClosed
	case <-ctx.Done():
		return Message{}, ctx.Err()
	}
	grace := c.disconnectAfter
	if _, limited := ctx.Deadline(); limited {
		grace = 0
	}
	for wait := time.Duration(0); ; wait = slice {
		if m, ok, err := c.receive(wait); ok || err != nil {
			return m, err
		}
		if err := ctx.Err(); err != nil {
			return Message{}, err
		}
		// The check is slow, so not in the first round, unless our time was up in the queue.
		if grace > 0 && (wait > 0 || time.Since(start) >= grace) {
			if gone, err := c.disconnected(start, grace); err != nil {
				return Message{}, err
			} else if gone {
				return Message{}, ErrDisconnected
			}
		}
	}
}

// TryReceive takes the next message if there is one, without waiting.
func (c *Consumer) TryReceive() (Message, bool, error) {
	return c.receive(0)
}

// Close closes the consumer. Calls in progress fail with [ErrClosed] within about 0.1
// seconds, unless they get a message; later ones at once. Closing again does nothing.
func (c *Consumer) Close() error {
	c.handle.close()
	return nil
}

func (c *Consumer) receive(wait time.Duration) (Message, bool, error) {
	if !c.handle.acquire() {
		return Message{}, false, ErrClosed
	}
	defer c.handle.release()
	shared := buffers.Get().(*[4096]byte)
	defer buffers.Put(shared)
	buf := shared[:]
	for {
		size, meta, ok, err := c.c.Receive(int32(wait.Milliseconds()), buf)
		if !ok {
			return Message{}, false, public(err)
		}
		if size > len(buf) {
			// The library keeps the message for us, unless another goroutine takes it first.
			buf = make([]byte, size)
			continue
		}
		data := buf[:size:size]
		if len(buf) == len(shared) {
			data = append(make([]byte, 0, size), data...)
		}
		return Message{Data: data, Meta: Meta(meta)}, true, nil
	}
}

// disconnected reports whether there was no producer for all of grace, both as far as this
// consumer knows and since start, when the caller began to wait.
func (c *Consumer) disconnected(start time.Time, grace time.Duration) (bool, error) {
	if !c.handle.acquire() {
		return false, ErrClosed
	}
	defer c.handle.release()
	alone, err := c.c.Disconnected()
	if err != nil {
		return false, public(err)
	}
	if !alone {
		c.aloneSince = time.Time{}
		return false, nil
	}
	now := time.Now()
	// Nobody looked for a while: there may have been a producer.
	if c.aloneSince.IsZero() || now.Sub(c.aloneSeen) > 10*slice {
		c.aloneSince = now
	}
	c.aloneSeen = now
	return now.Sub(c.aloneSince) >= grace && now.Sub(start) >= grace, nil
}
