package dmxp

import (
	"context"
	"fmt"
	"time"

	"github.com/neerajvipparla/DMXP-MPMC/go/internal/capi"
)

const (
	sendTimeout = 5 * time.Second
	// A producer that waits for room looks again after a pause that grows from first to last.
	firstPause = 10 * time.Microsecond
	lastPause  = time.Millisecond
)

// Producer sends messages to a channel. Goroutines may share it.
type Producer struct {
	handle handle
	c      *capi.Producer
}

// NewProducer opens a channel for sending, creating the region and the channel if needed.
// The channel is a name of 1 to 64 bytes, such as "jobs", or a number from "0" to "255". A
// channel that has a name can't be opened by its number.
func NewProducer(channel string, opts ...Option) (*Producer, error) {
	o, err := apply(opts)
	if err != nil {
		return nil, err
	}
	c, err := capi.OpenProducer(channel, o.Options)
	if err != nil {
		return nil, public(err)
	}
	return &Producer{handle: newHandle(c.Free), c: c}, nil
}

// Send sends a message. If the channel is full, it waits for room for up to 5 seconds and
// then fails with [ErrChannelFull].
func (p *Producer) Send(data []byte) error {
	if full, err := p.try(data); !full {
		return err
	}
	return p.wait(context.Background(), time.Now().Add(sendTimeout), data)
}

// SendContext is [Producer.Send], but waits until ctx ends instead of 5 seconds. If the
// channel was full until then, the error matches both ctx.Err() and [ErrChannelFull].
func (p *Producer) SendContext(ctx context.Context, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if full, err := p.try(data); !full {
		return err
	}
	return p.wait(ctx, time.Time{}, data)
}

// TrySend sends a message without waiting. It fails with [ErrChannelFull] if there is no room.
func (p *Producer) TrySend(data []byte) error {
	full, err := p.try(data)
	if full {
		return ErrChannelFull
	}
	return err
}

// Close closes the producer. Calls in progress, and later ones, fail with [ErrClosed].
// Closing again does nothing.
func (p *Producer) Close() error {
	p.handle.close()
	return nil
}

func (p *Producer) try(data []byte) (full bool, err error) {
	if !p.handle.acquire() {
		return false, ErrClosed
	}
	defer p.handle.release()
	full, err = p.c.TrySend(data)
	return full, public(err)
}

// wait tries until there is room, ctx ends or the deadline passes. Zero means no deadline.
func (p *Producer) wait(ctx context.Context, deadline time.Time, data []byte) error {
	pause := firstPause
	timer := time.NewTimer(pause)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
		case <-p.handle.done:
			return ErrClosed
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", ErrChannelFull, ctx.Err())
		}
		late := !deadline.IsZero() && !time.Now().Before(deadline)
		if full, err := p.try(data); !full {
			return err
		}
		if late {
			return ErrChannelFull
		}
		pause = min(2*pause, lastPause)
		timer.Reset(pause)
	}
}
