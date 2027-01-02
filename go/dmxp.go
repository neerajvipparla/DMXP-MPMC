// Package dmxp sends messages between processes on one machine through shared memory.
//
//	jobs, err := dmxp.NewProducer("jobs")
//	err = jobs.Send([]byte("hello"))
//
//	jobs, err := dmxp.NewConsumer("jobs")
//	message, err := jobs.Receive()
//
// Programs in other languages can use the same channel. They can start in any order. Each
// message goes to one receiver, at most once. All programs that share a region must trust
// each other.
//
// # Goroutines and threads
//
// Many goroutines may share a [Producer] or a [Consumer]; that is cheaper than one each.
// While goroutines wait for a message, one OS thread for each Consumer waits in the library.
// A region has room for 1,024 threads of all programs together.
package dmxp

import (
	"fmt"
	"math"
	"time"

	"github.com/neerajvipparla/DMXP-MPMC/go/internal/capi"
)

// Message is a received message.
type Message struct {
	Data []byte // belongs to the caller; never nil
	Meta Meta
}

// Meta describes a message.
type Meta struct {
	MessageID     uint64
	Time          time.Time // when it was sent
	ChannelID     uint32
	MessageType   uint32
	SenderPID     uint32
	SenderRuntime uint16
	Flags         uint16
}

// Option changes how a channel is opened.
type Option func(*options) error

type options struct {
	capi.Options
	disconnectAfter time.Duration
}

// WithRegion picks the shared-memory region. The default is the environment variable
// DMXP_REGION, or else the default region.
func WithRegion(name string) Option {
	return func(o *options) error {
		if name == "" {
			return &Error{capi.InvalidArg, "the region name is empty"}
		}
		o.Region = name
		return nil
	}
}

// WithCapacity makes sure that the channel has room for at least this many messages, a power
// of two. A smaller channel grows. Without this option a new channel has room for 1,024.
func WithCapacity(messages int) Option {
	return func(o *options) error {
		if messages < 1 || int64(messages) > math.MaxUint32 {
			return &Error{capi.InvalidArg, fmt.Sprintf("the capacity can't be %d", messages)}
		}
		o.Capacity = uint32(messages)
		return nil
	}
}

// WithDisconnectAfter makes [Consumer.Receive] fail with [ErrDisconnected] once the channel
// is empty and no live process has had a producer for it for this long. The default, 0, is to
// wait for ever. Producers ignore it.
func WithDisconnectAfter(d time.Duration) Option {
	return func(o *options) error {
		if d < 0 {
			return &Error{capi.InvalidArg, fmt.Sprintf("the time until disconnecting can't be %v", d)}
		}
		o.disconnectAfter = d
		return nil
	}
}

func apply(list []Option) (options, error) {
	var o options
	for _, option := range list {
		if err := option(&o); err != nil {
			return o, err
		}
	}
	return o, nil
}
