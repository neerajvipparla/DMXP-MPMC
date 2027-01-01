// Package capi is the only place that calls the C library (dmxp.h).
//
// It adds no locking: the caller makes sure that no call overlaps or follows Free.
// Comments that start with "contract:" mark what changes with the next C interface.
package capi

/*
#include <stdlib.h>
#include "dmxp.h"

// dmxp_last_error belongs to the OS thread, and Go may move a goroutine to another one
// between two calls. So each of these fetches the text before it returns to Go. The text
// is allocated, and NULL for results that are not failures.
typedef struct { int32_t code; char *text; } dmxpgo_status;
typedef struct { void *handle; dmxpgo_status status; } dmxpgo_opened;
typedef struct { dmxpgo_status status; size_t len; FFIMessageMeta meta; } dmxpgo_received;

static dmxpgo_status dmxpgo_result(int32_t code) {
    dmxpgo_status s = { code, NULL };
    if (code < 0 && code != DMXP_ERROR_EMPTY && code != DMXP_ERROR_TIMEOUT &&
        code != DMXP_ERROR_CHANNEL_FULL) {
        size_t size = dmxp_last_error(NULL, 0) + 1;
        s.text = malloc(size);
        if (s.text) dmxp_last_error(s.text, size);
    }
    return s;
}

static dmxpgo_opened dmxpgo_open_result(void *handle) {
    dmxpgo_opened r = { handle, { DMXP_SUCCESS, NULL } };
    if (!handle) r.status = dmxpgo_result(dmxp_last_error_code());
    return r;
}

// contract: dmxp_producer_open(channel, options)
static dmxpgo_opened dmxpgo_producer_open(uint32_t channel, uint32_t capacity) {
    return dmxpgo_open_result(dmxp_producer_new(channel, capacity));
}

// contract: dmxp_consumer_open(channel, options)
static dmxpgo_opened dmxpgo_consumer_open(uint32_t channel) {
    return dmxpgo_open_result(dmxp_consumer_new(channel));
}

static dmxpgo_status dmxpgo_grow(uint32_t channel, uint32_t capacity) {
    return dmxpgo_result(dmxp_channel_grow(channel, capacity, NULL));
}

// contract: dmxp_producer_send_timeout(handle, data, len, 0), because dmxp_producer_send
// will wait for room. The Go package waits by itself, without keeping an OS thread.
static dmxpgo_status dmxpgo_try_send(ProducerHandle *handle, const uint8_t *data, size_t len) {
    return dmxpgo_result(dmxp_producer_send(handle, data, len));
}

static dmxpgo_received dmxpgo_receive(ConsumerHandle *handle, int32_t timeout_ms,
                                      uint8_t *buf, size_t size) {
    dmxpgo_received r = { .len = size };
    int32_t code = dmxp_consumer_receive_ext(handle, timeout_ms, buf, &r.len, &r.meta);
    if (code == DMXP_ERROR_INVALID_ARG && r.len > size) r.status.code = code;
    else r.status = dmxpgo_result(code);
    return r;
}

static dmxpgo_status dmxpgo_disconnected(ConsumerHandle *handle) {
    return dmxpgo_result(dmxp_consumer_disconnected(handle));
}

// The library keeps no pointer that it is given and never calls Go.
#cgo noescape dmxpgo_try_send
#cgo nocallback dmxpgo_try_send
#cgo noescape dmxpgo_receive
#cgo nocallback dmxpgo_receive
*/
import "C"

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unsafe"
)

// Result codes of the library.
const (
	Success             = C.DMXP_SUCCESS
	NullPointer         = C.DMXP_ERROR_NULL_POINTER
	InvalidArg          = C.DMXP_ERROR_INVALID_ARG
	ChannelFull         = C.DMXP_ERROR_CHANNEL_FULL
	Empty               = C.DMXP_ERROR_EMPTY
	Internal            = C.DMXP_ERROR_INTERNAL
	Timeout             = C.DMXP_ERROR_TIMEOUT
	MessageTooLarge     = C.DMXP_ERROR_MESSAGE_TOO_LARGE
	Corrupt             = C.DMXP_ERROR_CORRUPT
	Disconnected        = C.DMXP_ERROR_DISCONNECTED
	IncompatibleVersion = C.DMXP_ERROR_INCOMPATIBLE_VERSION
	OutOfMemory         = C.DMXP_ERROR_OUT_OF_MEMORY
	NotFound            = C.DMXP_ERROR_NOT_FOUND
	Busy                = C.DMXP_ERROR_BUSY
)

// Error is a failure reported by the library.
type Error struct {
	Code int
	Text string
}

func (e *Error) Error() string { return e.Text }

// Options for opening a channel. Zero values mean the default.
type Options struct {
	Region   string
	Capacity uint32
}

// Meta is the library's description of a message.
type Meta struct {
	MessageID     uint64
	Time          time.Time
	ChannelID     uint32
	MessageType   uint32
	SenderPID     uint32
	SenderRuntime uint16
	Flags         uint16
}

// Producer is an open producer handle.
type Producer struct{ handle *C.ProducerHandle }

// Consumer is an open consumer handle.
type Consumer struct{ handle *C.ConsumerHandle }

// take turns a status into an error and frees its text.
func take(s C.dmxpgo_status) error {
	if s.code >= 0 {
		return nil
	}
	e := &Error{Code: int(s.code)}
	if s.text != nil {
		e.Text = C.GoString(s.text)
		C.free(unsafe.Pointer(s.text))
	}
	return e
}

// contract: dmxp_producer_open and dmxp_consumer_open take the name and the region, so that
// only the check for zero bytes stays, which C can't see.
func channelNumber(channel string, o Options) (C.uint32_t, error) {
	if strings.IndexByte(channel, 0) >= 0 || strings.IndexByte(o.Region, 0) >= 0 {
		return 0, &Error{InvalidArg, "a channel or region name can't contain a zero byte"}
	}
	if o.Region != "" {
		return 0, fmt.Errorf("this version can't choose a region in code; set DMXP_REGION: %w", errors.ErrUnsupported)
	}
	if channel == "" {
		return 0, &Error{InvalidArg, "the channel name is empty"}
	}
	if strings.Trim(channel, "0123456789") != "" {
		return 0, fmt.Errorf("channel %q: this version supports only numbers, such as \"7\": %w", channel, errors.ErrUnsupported)
	}
	number, err := strconv.ParseUint(channel, 10, 32)
	if err != nil {
		return 0, &Error{InvalidArg, "channel numbers are 0 to 255, not " + channel}
	}
	return C.uint32_t(number), nil
}

const defaultCapacity = 1024

// OpenProducer opens a producer, creating the region and the channel if needed.
func OpenProducer(channel string, o Options) (*Producer, error) {
	number, err := channelNumber(channel, o)
	if err != nil {
		return nil, err
	}
	// contract: dmxp_producer_open takes capacity 0 for the default, and grows the channel.
	capacity := C.uint32_t(o.Capacity)
	if capacity == 0 {
		capacity = defaultCapacity
	}
	opened := C.dmxpgo_producer_open(number, capacity)
	if err := take(opened.status); err != nil {
		return nil, err
	}
	p := &Producer{(*C.ProducerHandle)(opened.handle)}
	if o.Capacity != 0 {
		if err := take(C.dmxpgo_grow(number, capacity)); err != nil {
			p.Free()
			return nil, err
		}
	}
	return p, nil
}

// OpenConsumer opens a consumer, creating the region and the channel if needed.
func OpenConsumer(channel string, o Options) (*Consumer, error) {
	number, err := channelNumber(channel, o)
	if err != nil {
		return nil, err
	}
	// contract: dmxp_consumer_open creates what is missing. Today only a producer does.
	p, err := OpenProducer(channel, o)
	if err != nil {
		return nil, err
	}
	defer p.Free()
	opened := C.dmxpgo_consumer_open(number)
	if err := take(opened.status); err != nil {
		return nil, err
	}
	return &Consumer{(*C.ConsumerHandle)(opened.handle)}, nil
}

func pointer(b []byte) *C.uint8_t { return (*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(b))) }

// TrySend sends data without waiting. full is not an error.
func (p *Producer) TrySend(data []byte) (full bool, err error) {
	s := C.dmxpgo_try_send(p.handle, pointer(data), C.size_t(len(data)))
	if s.code == Success {
		return false, nil
	}
	if s.code == ChannelFull {
		return true, nil
	}
	return false, take(s)
}

// Free closes the producer.
func (p *Producer) Free() { C.dmxp_producer_free(p.handle) }

// Receive waits up to timeoutMS for a message and copies it into buf, which can't be empty.
// It returns the message's size, and whether there was one. A size larger than buf means that
// the handle keeps the message: call again at once with room for it.
func (c *Consumer) Receive(timeoutMS int32, buf []byte) (size int, meta Meta, ok bool, err error) {
	r := C.dmxpgo_receive(c.handle, C.int32_t(timeoutMS), pointer(buf), C.size_t(len(buf)))
	switch {
	case r.status.code == Success, r.status.code == InvalidArg && int(r.len) > len(buf):
		return int(r.len), Meta{
			MessageID:     uint64(r.meta.message_id),
			Time:          time.Unix(0, int64(r.meta.timestamp_ns)),
			ChannelID:     uint32(r.meta.channel_id),
			MessageType:   uint32(r.meta.message_type),
			SenderPID:     uint32(r.meta.sender_pid),
			SenderRuntime: uint16(r.meta.sender_runtime),
			Flags:         uint16(r.meta.flags),
		}, true, nil
	case r.status.code == Empty, r.status.code == Timeout:
		return 0, Meta{}, false, nil
	}
	return 0, Meta{}, false, take(r.status)
}

// Disconnected reports whether the channel is empty and has no live producer. It opens files,
// so don't call it for every message.
func (c *Consumer) Disconnected() (bool, error) {
	s := C.dmxpgo_disconnected(c.handle)
	return s.code == 1, take(s)
}

// Free closes the consumer.
func (c *Consumer) Free() { C.dmxp_consumer_free(c.handle) }
