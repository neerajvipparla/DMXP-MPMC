// Receive the messages sent by ../py_producer.py on channel 100.
//
// From this directory: cargo build, then go run main.go
package main

/*
#cgo CFLAGS: -I${SRCDIR}/../../include
#cgo LDFLAGS: -L${SRCDIR}/../../target/debug -ldmxp -Wl,-rpath,${SRCDIR}/../../target/debug
#include <stdlib.h>
#include "dmxp.h"
*/
import "C"

import (
	"fmt"
	"os"
	"runtime"
	"unsafe"
)

func lastError() string {
	var text [256]C.char
	C.dmxp_last_error(&text[0], C.size_t(len(text)))
	return C.GoString(&text[0])
}

func main() {
	// dmxp_last_error is per OS thread.
	runtime.LockOSThread()

	channel := C.CString("100")
	defer C.free(unsafe.Pointer(channel))
	fmt.Println("Go consumer connecting to channel 100...")

	handle := C.dmxp_consumer_open(channel, nil)
	if handle == nil {
		fmt.Println(lastError())
		os.Exit(1)
	}
	defer C.dmxp_consumer_free(handle)

	buffer := make([]byte, 1024)
	var meta C.FFIMessageMeta

	for {
		outLen := C.size_t(len(buffer))
		res := C.dmxp_consumer_receive_ext(
			handle,
			1000, // ms
			(*C.uint8_t)(unsafe.Pointer(&buffer[0])),
			&outLen,
			&meta,
		)

		switch {
		case res == C.DMXP_SUCCESS:
			fmt.Printf("Go received: '%s'\n", buffer[:outLen])
			fmt.Printf("   Metadata -> PID: %d, MsgID: %d\n", meta.sender_pid, meta.message_id)
		case res == C.DMXP_ERROR_TIMEOUT:
			// nothing yet
		case res == C.DMXP_ERROR_INVALID_ARG && int(outLen) > len(buffer):
			// the message is kept for us; ask again with room for it
			buffer = make([]byte, int(outLen))
		case res == C.DMXP_ERROR_CORRUPT:
			fmt.Println("Skipped:", lastError())
		default:
			fmt.Printf("Error %d: %s\n", res, lastError())
			return
		}
	}
}
