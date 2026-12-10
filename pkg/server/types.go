package server

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ops-proxy/pkg/metrics"
	"github.com/ops-proxy/pkg/types"
	"github.com/prometheus/client_golang/prometheus"
)

// ProxyServer proxy server
type ProxyServer struct {
	// mu guards clients, services and peerServices.
	//
	// Go maps abort the whole process ("fatal error: concurrent map read and
	// map write") when read and written concurrently, and that abort cannot be
	// recovered. Every connection is handled in its own goroutine, so these
	// three maps are touched from many goroutines at once: every access must
	// hold mu. Read-only paths take RLock; mutating paths take Lock.
	//
	// mu is NOT reentrant. A method that already holds it must not call another
	// method that acquires it again - use an unexported, lock-free helper for
	// the inner logic instead (see servicesTableLinesLocked).
	mu sync.RWMutex

	clients   map[string]*types.ClientInfo
	services  map[string]*types.ClientInfo
	registry  *prometheus.Registry
	collector *metrics.Collector

	// peerServices stores services from remote peers
	// Key: peer IP address, Value: PeerServices struct
	// Guarded by mu.
	peerServices map[string]*types.PeerServices

	// pendingData is used to pair a proxy request with the next DATA connection from client.
	// Keyed by proxy-id. Supports concurrency per name.
	pendingData map[string]chan net.Conn
	pendingLock sync.Mutex
	nextProxyID atomic.Uint64

	// accept EOF log throttling (to avoid flooding debug logs)
	acceptEOFLock       sync.Mutex
	acceptEOFLastLogAt  time.Time
	acceptEOFSuppressed int
}
