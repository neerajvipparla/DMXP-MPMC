package dmxp

import "sync/atomic"

// handle counts the calls that use a C handle, so that it is freed once, and only when no
// call uses it.
type handle struct {
	state atomic.Int64  // calls in progress, plus closedBit
	done  chan struct{} // closed by close, for those that wait in Go
	free  func()
}

const closedBit = 1 << 62

func newHandle(free func()) handle {
	return handle{done: make(chan struct{}), free: free}
}

// acquire reports whether the handle may be used, until release.
func (h *handle) acquire() bool {
	for {
		n := h.state.Load()
		if n&closedBit != 0 {
			return false
		}
		if h.state.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

func (h *handle) release() {
	if h.state.Add(-1) == closedBit {
		h.free()
	}
}

// close stops new calls. The last call in progress frees the handle.
func (h *handle) close() {
	for {
		n := h.state.Load()
		if n&closedBit != 0 {
			return
		}
		if h.state.CompareAndSwap(n, n|closedBit) {
			close(h.done)
			if n == 0 {
				h.free()
			}
			return
		}
	}
}
