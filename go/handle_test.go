package dmxp

import (
	"sync"
	"sync/atomic"
	"testing"
)

// The library must be told to free a handle once, and never while a call uses it.
func TestHandleIsFreedOnceAndNotInUse(t *testing.T) {
	for range 2000 {
		var using, freed atomic.Int32
		h := newHandle(func() {
			if using.Load() != 0 {
				t.Error("freed while in use")
			}
			freed.Add(1)
		})
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 20 {
					if !h.acquire() {
						return
					}
					using.Add(1)
					using.Add(-1)
					h.release()
				}
				if i%2 == 0 {
					h.close()
				}
			}()
		}
		wg.Wait()
		h.close()
		if freed.Load() != 1 {
			t.Fatalf("freed %d times", freed.Load())
		}
		if h.acquire() {
			t.Fatal("a closed handle can be used")
		}
	}
}
