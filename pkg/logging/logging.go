package logging

import (
	"fmt"
	"log"
	"os"
	"sync"
)

var (
	peerID     string
	peerIDOnce sync.Once

	// Async logging channel and worker.
	//
	// logMu guards every read and write of logChan and the closed flag. The
	// send must happen while holding it: otherwise a goroutine can fetch the
	// channel just before Flush closes it and then send on a closed channel,
	// which panics unrecoverably and kills the process on shutdown.
	logChan   chan string
	logWorker sync.Once
	logWg     sync.WaitGroup
	logMu     sync.Mutex
	logClosed bool
)

// errLogClosed is returned by the non-blocking send when logging has been shut
// down, so callers can fall back to writing directly.
func sendLocked(msg string) bool {
	if logClosed {
		return false
	}
	select {
	case logChan <- msg:
		return true
	default:
		// Channel is full, log directly to avoid blocking.
		log.Print(msg)
		return true
	}
}

// initLogWorker starts the async log worker goroutine
func initLogWorker() {
	logMu.Lock()
	defer logMu.Unlock()

	if logClosed {
		return
	}
	logWorker.Do(func() {
		// Create buffered channel to avoid blocking
		// Buffer size: 1000 messages
		logChan = make(chan string, 1000)

		logWg.Add(1)
		go func() {
			defer logWg.Done()
			for msg := range logChan {
				log.Print(msg)
			}
		}()
	})
}

// GetPeerID returns the unique peer ID for this instance
func GetPeerID() string {
	peerIDOnce.Do(func() {
		// Try PEER_ID first (allows fixed peer ID), then POD_NAME, then HOSTNAME, then generate a short ID
		peerID = os.Getenv("PEER_ID")
		if peerID == "" {
			peerID = os.Getenv("POD_NAME")
		}
		if peerID == "" {
			peerID = os.Getenv("HOSTNAME")
		}
		if peerID == "" {
			// Generate a short ID from hostname or use a default
			hostname, _ := os.Hostname()
			if hostname != "" {
				// Use last 8 chars of hostname as fallback
				if len(hostname) > 8 {
					peerID = hostname[len(hostname)-8:]
				} else {
					peerID = hostname
				}
			} else {
				peerID = "unknown"
			}
		}
	})
	return peerID
}

// Logf logs a formatted message (async, non-blocking)
func Logf(format string, v ...interface{}) {
	initLogWorker()
	msg := fmt.Sprintf(format, v...)

	logMu.Lock()
	sendLocked(msg)
	logMu.Unlock()
}

// Log logs a message (async, non-blocking)
func Log(v ...interface{}) {
	initLogWorker()
	msg := fmt.Sprint(v...)

	logMu.Lock()
	sendLocked(msg)
	logMu.Unlock()
}

// Fatalf logs a fatal error and exits (synchronous for fatal errors)
func Fatalf(format string, v ...interface{}) {
	msg := fmt.Sprintf(format, v...)
	// Drain queued messages first: os.Exit below skips deferred Flush, so the
	// most diagnostic log line would otherwise be lost.
	Flush()
	log.Fatalf("%s", msg)
}

// Flush waits for all pending log messages to be written.
//
// Idempotent and safe to call concurrently with Logf/Log. It closes the channel
// under logMu and never re-creates a worker afterwards, so logging after a Flush
// falls back to direct writes instead of panicking on a closed channel.
func Flush() {
	logMu.Lock()
	defer logMu.Unlock()

	if logClosed {
		return
	}
	logClosed = true
	if logChan != nil {
		close(logChan)
		logWg.Wait()
		logChan = nil
	}
}
