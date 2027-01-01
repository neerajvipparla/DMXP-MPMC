package dmxp

import (
	"errors"

	"github.com/neerajvipparla/DMXP-MPMC/go/internal/capi"
)

// Error is a failure reported by the library. Compare it with the Err variables below using
// [errors.Is].
type Error struct {
	Code    int // a DMXP_ERROR value of the C interface
	Message string
}

func (e *Error) Error() string { return "dmxp: " + e.Message }

// Is reports whether target is an Error with the same code.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Code == e.Code
}

// Errors to compare with, using [errors.Is].
var (
	ErrChannelFull         error = &Error{capi.ChannelFull, "the channel is full"}
	ErrDisconnected        error = &Error{capi.Disconnected, "the channel is empty and has no live producer"}
	ErrNotFound            error = &Error{capi.NotFound, "no such region or channel"}
	ErrMessageTooLarge     error = &Error{capi.MessageTooLarge, "the message is too large"}
	ErrOutOfMemory         error = &Error{capi.OutOfMemory, "out of shared memory or table entries"}
	ErrIncompatibleVersion error = &Error{capi.IncompatibleVersion, "the region belongs to another version"}
	// ErrBusy means that a channel can't grow until messages from before its last growth
	// have been received.
	ErrBusy error = &Error{capi.Busy, "the channel is busy"}
	// ErrCorrupt means that one message was lost. Keep receiving.
	ErrCorrupt         error = &Error{capi.Corrupt, "a message was lost"}
	ErrInvalidArgument error = &Error{capi.InvalidArg, "invalid argument"}
	ErrInternal        error = &Error{capi.Internal, "internal error"}

	// ErrClosed is returned by calls on a closed Producer or Consumer.
	ErrClosed = errors.New("dmxp: closed")
)

// public turns an error of the C layer into one of ours.
func public(err error) error {
	if e, ok := err.(*capi.Error); ok {
		return &Error{e.Code, e.Text}
	}
	return err
}
