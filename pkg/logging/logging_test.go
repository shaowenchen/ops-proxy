package logging

import (
	"fmt"
	"sync"
	"testing"
)

// TestFlushConcurrentWithLogf is the regression test for a shutdown-time process
// crash.
//
// Logf released logMu before sending on logChan, while Flush() closed that
// channel while holding logMu. A goroutine that had already fetched the channel
// could then send on it after the close -> "send on closed channel", which is an
// unrecoverable panic that kills the process. The window is real in production:
// on SIGTERM main calls Flush() while forwarding and heartbeat goroutines are
// still logging.
//
// Run with -race; both the panic and the data race on logChan/logWorker show up
// without the fix.
func TestFlushConcurrentWithLogf(t *testing.T) {
	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Writers keep logging while Flush runs.
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("Logf panicked: %v", r)
				}
			}()
			for {
				select {
				case <-stop:
					return
				default:
					Logf("writer %d message", i)
				}
			}
		}(i)
	}

	// Flush repeatedly, racing the writers.
	for i := 0; i < 50; i++ {
		Flush()
	}

	close(stop)
	wg.Wait()
}

// TestLogAfterFlushStillWorks pins that logging is usable after a Flush, so a
// shutdown-and-flush in one code path cannot silence later logging.
func TestLogAfterFlushStillWorks(t *testing.T) {
	Logf("before flush")
	Flush()

	defer func() {
		if r := recover(); r != nil {
			t.Errorf("logging after Flush panicked: %v", r)
		}
	}()
	Logf("after flush")
	Flush()
}

// TestConcurrentLogf ensures the hot path is race-free on its own.
func TestConcurrentLogf(t *testing.T) {
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				Logf("msg %d-%d", i, j)
				Log(fmt.Sprintf("plain %d-%d", i, j))
			}
		}(i)
	}
	wg.Wait()
	Flush()
}
