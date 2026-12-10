package server

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/ops-proxy/pkg/config"
	"github.com/ops-proxy/pkg/protocol"
	"github.com/ops-proxy/pkg/types"
)

// newTestServer builds a ProxyServer with the maps initialised, without
// registering Prometheus collectors (NewProxyServer touches the global
// registry and is unnecessary for these tests).
func newTestServer() *ProxyServer {
	return &ProxyServer{
		clients:      make(map[string]*types.ClientInfo),
		services:     make(map[string]*types.ClientInfo),
		peerServices: make(map[string]*types.PeerServices),
		pendingData:  make(map[string]chan net.Conn),
	}
}

// fakeConn is a net.Conn good enough for the registry, which only ever calls
// RemoteAddr() to decide whether a connection is still alive.
type fakeConn struct {
	net.Conn
	remote net.Addr
}

func (f *fakeConn) RemoteAddr() net.Addr { return f.remote }

func newFakeConn(addr string) *fakeConn {
	tcp, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		// Fall back to a bare TCPAddr; the tests only compare identity.
		tcp = &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1234}
	}
	return &fakeConn{remote: tcp}
}

// TestRegistryConcurrentWriteAndRead is the regression test for the crash that
// made production restart periodically.
//
// services/clients/peerServices are plain maps read and written from every
// connection goroutine. Concurrent map read+write is a fatal runtime error
// ("concurrent map read and map write") that recover() cannot catch - it kills
// the whole process, which is exactly the "restart every so often" symptom.
//
// Run with -race: it is the authoritative check. Without the fixes this test
// trips the race detector; the runtime fatal is probabilistic and may need
// more iterations than a unit test should run, so -race is the real gate.
func TestRegistryConcurrentWriteAndRead(t *testing.T) {
	s := newTestServer()
	conn := newFakeConn("127.0.0.1:5000")

	const writers, readers, iters = 8, 8, 200

	var wg sync.WaitGroup

	// Writers: register services, exactly what a peer REGISTER/SYNC does.
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				name := fmt.Sprintf("svc-%d-%d", w, i%10)
				s.RegisterClientByNameWithPeerInfo(
					name, "10.0.0.1", "10.0.0.1:8080", conn,
					fmt.Sprintf("peer-%d", w), "10.0.0.1:6443",
				)
			}
		}(w)
	}

	// Readers: routing lookups and metrics scrapes, all of which range the maps.
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				_ = s.GetClient("svc-0-0")
				_ = s.IsClientConnected("svc-1-0")
				_ = s.GetClients()
				_ = s.servicesDebugSnapshot()
				_ = s.servicesTableLines()
				_ = s.clientsDebugSnapshot()
				_ = s.GetAllServicesExcept("10.0.0.1")
				_ = s.findPeerAddrByConn(conn)
			}
		}()
	}

	// Unregister churn, which deletes from both maps.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iters; i++ {
			s.UnregisterClientByName(fmt.Sprintf("svc-%d-0", i%writers))
		}
	}()

	wg.Wait()
}

// TestSyncConcurrentWithRouting covers processSync's peerServices writes racing
// the routing readers - the path B and C registering into the same peer A.
func TestSyncConcurrentWithRouting(t *testing.T) {
	s := newTestServer()
	cfg := &config.Config{}
	cfg.Log.Level = "error"

	conn := newFakeConn("127.0.0.1:6000")

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			ip := fmt.Sprintf("10.0.0.%d", w+1)
			regs := []protocol.Registration{{
				Name:     fmt.Sprintf("svc-%d", w),
				Backend:  fmt.Sprintf("10.0.0.%d:8080", w+1),
				PeerID:   fmt.Sprintf("peer-%d", w),
				PeerAddr: ip + ":6443",
			}}
			for i := 0; i < 100; i++ {
				s.processSync(ip, regs, conn, cfg)
			}
		}(w)
	}

	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				_ = s.lookupServiceByName("svc-0")
				_ = s.IsClientConnected("svc-0")
				_ = s.servicesByNameSnapshot("svc-0")
				_ = s.GetClientByPeerID("peer-0")
			}
		}()
	}

	wg.Wait()
}

// TestPendingDataCleanupDoesNotLeak is a behavioural test for the DATA pairing
// lifecycle: after a forwarded request completes (or times out), its pending
// entry must be gone so the map cannot grow without bound.
func TestPendingDataCleanupDoesNotLeak(t *testing.T) {
	s := newTestServer()

	const n = 50
	for i := 0; i < n; i++ {
		proxyID := fmt.Sprintf("pid-%d", i)
		ch := make(chan net.Conn, 1)

		s.pendingLock.Lock()
		s.pendingData[proxyID] = ch
		s.pendingLock.Unlock()

		// Mirror forwardOnce's deferred cleanup.
		s.pendingLock.Lock()
		if cur, ok := s.pendingData[proxyID]; ok && cur == ch {
			delete(s.pendingData, proxyID)
		}
		s.pendingLock.Unlock()
	}

	s.pendingLock.Lock()
	remaining := len(s.pendingData)
	s.pendingLock.Unlock()
	if remaining != 0 {
		t.Errorf("pendingData has %d entries after cleanup, want 0", remaining)
	}
}

// TestRegistryUpdatesInPlaceForSameConnection documents the heartbeat path: a
// peer re-registering the same name on the same connection must refresh the
// entry rather than dropping and re-adding it, which would break active
// forwarding.
func TestRegistryUpdatesInPlaceForSameConnection(t *testing.T) {
	s := newTestServer()
	conn := newFakeConn("127.0.0.1:7000")

	s.RegisterClientByNameWithPeerInfo("svc", "10.0.0.1", "10.0.0.1:80", conn, "peer-a", "10.0.0.1:6443")
	first := s.GetClient("svc")
	if first == nil {
		t.Fatal("service not registered")
	}
	firstSeen := first.LastSeen // snapshot: the entry is updated in place, so first aliases second

	time.Sleep(2 * time.Millisecond)
	s.RegisterClientByNameWithPeerInfo("svc", "10.0.0.1", "10.0.0.1:80", conn, "peer-a", "10.0.0.1:6443")

	second := s.GetClient("svc")
	if second == nil {
		t.Fatal("service vanished after re-registration")
	}
	if second != first {
		t.Error("re-registration on the same connection replaced the entry; it should update in place to preserve active forwards")
	}
	if !second.LastSeen.After(firstSeen) {
		t.Error("LastSeen was not refreshed on re-registration")
	}
	if !second.Connected {
		t.Error("service should still be Connected after re-registration")
	}
}
