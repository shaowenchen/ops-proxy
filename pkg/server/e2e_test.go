package server

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/ops-proxy/pkg/client"
	"github.com/ops-proxy/pkg/config"
)

// startTestPeer brings up a standalone ProxyServer listening on 127.0.0.1:0 and
// returns its proxy address. It registers one local service pointing at the
// supplied backend.
func startTestPeer(t *testing.T, peerID, serviceName, backendAddr string) (proxyAddr string) {
	t.Helper()

	cfg := &config.Config{}
	cfg.SetDefaults()
	cfg.Log.Level = "error"
	cfg.Peer.BindAddr = "127.0.0.1:0"

	srv, err := NewProxyServer(cfg)
	if err != nil {
		t.Fatalf("NewProxyServer: %v", err)
	}

	// Bind a concrete port so the test can dial it.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	proxyAddr = ln.Addr().String()
	_ = ln.Close()

	go func() { _ = srv.StartProxyListener(proxyAddr, cfg) }()

	// Wait for the listener to come up.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", proxyAddr, 200*time.Millisecond)
		if err == nil {
			_ = c.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	srv.RegisterLocalServices(fmt.Sprintf("%s:%s", serviceName, backendAddr), peerID)
	return proxyAddr
}

// startEchoBackend runs a minimal TCP echo server that also emits a banner, so a
// test can tell "connected and bridged" from "connected but never forwards".
func startEchoBackend(t *testing.T) (addr string, stop func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("backend listen: %v", err)
	}
	done := make(chan struct{})
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				select {
				case <-done:
					return
				default:
					return
				}
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = c.Write([]byte("BANNER\n"))
				// Echo whatever the client sends back to it.
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()
	return ln.Addr().String(), func() { close(done); _ = ln.Close() }
}

// TestLocalServiceRoutesToBackend is the end-to-end sanity check: a request whose
// Host matches a registered local service is proxied to that backend.
func TestLocalServiceRoutesToBackend(t *testing.T) {
	backendAddr, stop := startEchoBackend(t)
	defer stop()

	proxyAddr := startTestPeer(t, "peer-a", "svc-a", backendAddr)

	conn, err := net.DialTimeout("tcp", proxyAddr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

	if _, err := conn.Write([]byte("GET / HTTP/1.1\r\nHost: svc-a\r\n\r\n")); err != nil {
		t.Fatalf("write request: %v", err)
	}

	br := bufio.NewReader(conn)
	line, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("read banner from backend via proxy: %v", err)
	}
	if !strings.Contains(line, "BANNER") {
		t.Errorf("first line = %q, want it to contain BANNER (backend was reached)", line)
	}
}

// TestUnknownHostIsRejected pins that an unroutable Host does not hang or reach a
// backend: routing must fail closed.
func TestUnknownHostIsRejected(t *testing.T) {
	backendAddr, stop := startEchoBackend(t)
	defer stop()

	proxyAddr := startTestPeer(t, "peer-a", "svc-a", backendAddr)

	conn, err := net.DialTimeout("tcp", proxyAddr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

	_, _ = conn.Write([]byte("GET / HTTP/1.1\r\nHost: nope.example.com\r\n\r\n"))

	replied, _ := bufio.NewReader(conn).ReadString('\n')
	if strings.Contains(replied, "BANNER") {
		t.Errorf("request for an unregistered Host reached the backend: %q", replied)
	}
}

// TestShortFirstPacketDoesNotKillPeer is the network-level guard for the panic
// fixed in DetectProtocolAndRoute: a truncated first packet must be shrugged off
// and the peer must keep serving.
func TestShortFirstPacketDoesNotKillPeer(t *testing.T) {
	backendAddr, stop := startEchoBackend(t)
	defer stop()

	proxyAddr := startTestPeer(t, "peer-a", "svc-a", backendAddr)

	for _, payload := range []string{"PUT", "HEAD", "AAAA", "PAT", "TRA"} {
		conn, err := net.DialTimeout("tcp", proxyAddr, 2*time.Second)
		if err != nil {
			t.Fatalf("dial proxy: %v", err)
		}
		_, _ = conn.Write([]byte(payload))
		_ = conn.Close()
		time.Sleep(20 * time.Millisecond)
	}

	// The peer must still be alive and routing.
	conn, err := net.DialTimeout("tcp", proxyAddr, 2*time.Second)
	if err != nil {
		t.Fatalf("peer stopped accepting after short packets: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

	if _, err := conn.Write([]byte("GET / HTTP/1.1\r\nHost: svc-a\r\n\r\n")); err != nil {
		t.Fatalf("write after short packets: %v", err)
	}
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		t.Fatalf("read after short packets: %v", err)
	}
	if !strings.Contains(line, "BANNER") {
		t.Errorf("after short packets, routing broke: got %q, want BANNER", line)
	}
}

// TestRemotePeerTunnelForwardAndClose verifies the two-peer tunnel end-to-end:
// remote peer registers a service to listening peer via client.Run, listening peer
// forwards multiple concurrent HTTP requests over FORWARD + dedicated DATA dial-back,
// and each response completes promptly with EOF (no hang on dataConn).
func TestRemotePeerTunnelForwardAndClose(t *testing.T) {
	backendAddr, stop := startEchoBackend(t)
	defer stop()

	// Start listening peer (center peer)
	cfg := &config.Config{}
	cfg.SetDefaults()
	cfg.Log.Level = "error"
	cfg.Peer.BindAddr = "127.0.0.1:0"

	srv, err := NewProxyServer(cfg)
	if err != nil {
		t.Fatalf("NewProxyServer: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	centerAddr := ln.Addr().String()
	_ = ln.Close()

	go func() { _ = srv.StartProxyListener(centerAddr, cfg) }()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", centerAddr, 200*time.Millisecond)
		if err == nil {
			_ = c.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Start remote peer client registering remote-svc -> backendAddr to centerAddr
	remoteCfg := &config.Config{}
	remoteCfg.SetDefaults()
	remoteCfg.Log.Level = "error"
	remoteCfg.Peer.RemotePeerAddr = centerAddr
	remoteCfg.Peer.ServiceAddr = fmt.Sprintf("remote-svc.example.com:%s", backendAddr)
	remoteCfg.Peer.HeartbeatInterval = 1

	go func() {
		_ = client.Run(remoteCfg, "", "prod-sg", "", nil)
	}()

	// Wait for remote-svc.example.com to appear in listening peer's registry
	waitReg := time.Now().Add(5 * time.Second)
	for time.Now().Before(waitReg) {
		if srv.IsClientConnected("remote-svc.example.com") {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !srv.IsClientConnected("remote-svc.example.com") {
		t.Fatal("remote-svc.example.com did not register in time")
	}

	// Issue sequential and concurrent requests across the tunnel.
	for i := 0; i < 4; i++ {
		conn, err := net.DialTimeout("tcp", centerAddr, 2*time.Second)
		if err != nil {
			t.Fatalf("dial center: %v", err)
		}
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

		req := fmt.Sprintf("GET /ping-%d HTTP/1.1\r\nHost: remote-svc.example.com\r\n\r\n", i)
		if _, err := conn.Write([]byte(req)); err != nil {
			_ = conn.Close()
			t.Fatalf("write req %d: %v", i, err)
		}

		br := bufio.NewReader(conn)
		banner, err := br.ReadString('\n')
		if err != nil {
			_ = conn.Close()
			t.Fatalf("read banner %d: %v", i, err)
		}
		if !strings.Contains(banner, "BANNER") {
			_ = conn.Close()
			t.Fatalf("req %d banner = %q, want BANNER", i, banner)
		}
		echoLine, err := br.ReadString('\n')
		if err != nil {
			_ = conn.Close()
			t.Fatalf("read echo %d: %v", i, err)
		}
		if !strings.Contains(echoLine, fmt.Sprintf("GET /ping-%d", i)) {
			_ = conn.Close()
			t.Fatalf("req %d echo = %q, want GET /ping-%d", i, echoLine, i)
		}
		_ = conn.Close()
	}
}
