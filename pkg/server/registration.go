package server

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"

	"github.com/ops-proxy/pkg/config"
	"github.com/ops-proxy/pkg/logging"
	"github.com/ops-proxy/pkg/protocol"
	"github.com/ops-proxy/pkg/proxy"
	"github.com/ops-proxy/pkg/routing"
	"github.com/ops-proxy/pkg/types"
)

// HandleClientRegistration handles client registration
// Supports registering multiple name:backend_addr combinations in one connection
// Protocol format:
//   - Single registration: "REGISTER:name:backend_addr"
//   - Multiple registrations: "REGISTER:name1:backend1,name2:backend2,name3:backend3"
func (s *ProxyServer) HandleClientRegistration(conn net.Conn, cfg *config.Config) {
	reader := bufio.NewReader(conn)
	remote := ""
	if conn != nil && conn.RemoteAddr() != nil {
		remote = conn.RemoteAddr().String()
	}

	// Read first line to determine connection type.
	conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	firstLine, err := reader.ReadString('\n')
	conn.SetReadDeadline(time.Time{})
	if err != nil {
		if cfg != nil && cfg.Log.Level == "debug" {
			logging.Logf("[debug] registration read error (remote=%s err=%v)", remote, err)
		}
		if err.Error() != "EOF" {
			logging.Logf("Error reading registration: %v", err)
		}
		_ = conn.Close()
		return
	}

	firstLine = strings.TrimSpace(firstLine)

	// Get client IP early for logging
	clientIP := ""
	if conn != nil && conn.RemoteAddr() != nil {
		if tcpAddr, ok := conn.RemoteAddr().(*net.TCPAddr); ok {
			clientIP = tcpAddr.IP.String()
		} else {
			clientIP = conn.RemoteAddr().String()
		}
	}

	// DATA connection: "DATA:<proxy-id>"
	// Used as a per-request data tunnel (one request -> one data connection).
	if proxyID, ok := protocol.ParseDataLine(firstLine); ok {
		if cfg != nil && cfg.Log.Level == "debug" {
			logging.Logf("[debug] DATA connection request (remote=%s proxy_id=%s)", clientIP, proxyID)
		}
		if proxyID == "" {
			if cfg != nil && cfg.Log.Level == "debug" {
				logging.Logf("[debug] invalid DATA message (remote=%s)", clientIP)
			}
			logging.Logf("Invalid DATA message")
			_ = conn.Close()
			return
		}

		s.pendingLock.Lock()
		ch := s.pendingData[proxyID]
		if ch != nil {
			delete(s.pendingData, proxyID)
		}
		s.pendingLock.Unlock()

		if ch == nil {
			if cfg != nil && cfg.Log.Level == "debug" {
				logging.Logf("[debug] unexpected DATA connection (remote=%s proxy_id=%s reason=no_pending_forward)", clientIP, proxyID)
			}
			logging.Logf("Unexpected DATA connection for proxy-id=%s (no pending forward)", proxyID)
			if s.collector != nil {
				s.collector.RecordDataUnexpected()
			}
			_ = conn.Close()
			return
		}

		if cfg != nil && cfg.Log.Level == "debug" {
			logging.Logf("[debug] DATA connection matched (remote=%s proxy_id=%s)", clientIP, proxyID)
		}
		// Hand off the connection to the waiting proxy goroutine.
		// Keep a reference on the server to close any timed-out connection cleanly.
		select {
		case ch <- conn:
			return
		default:
			logging.Logf("[data] DATA connection arrived after waiter timed out proxy_id=%s (remote=%s), closing", proxyID, clientIP)
			if s.collector != nil {
				s.collector.RecordDataUnexpected()
			}
			_ = conn.Close()
			return
		}
	}

	// Otherwise this is a control connection that should send REGISTER lines.
	defer func() {
		s.UnregisterClientsByConn(conn)
		_ = conn.Close()
	}()

	// Ensure clientIP is set for TCP connections
	if clientIP == "" {
		if tcpAddr, ok := conn.RemoteAddr().(*net.TCPAddr); ok {
			clientIP = tcpAddr.IP.String()
		} else {
			clientIP = conn.RemoteAddr().String()
		}
	}

	processRegister := func(message string) {
		// Parse first so we can tag every log line for this registration with the
		// peer that sent it: this lets operators filter one peer's full event
		// stream with grep '\[peer=<id>\]'. Before the peer_id is known (invalid
		// message), fall back to the source IP so the prefix position is stable.
		regs, ok := protocol.ParseRegisterLine(message)
		if !ok {
			logging.Logf("[register][peer=%s] invalid registration message: %q", clientIP, message)
			_, _ = conn.Write([]byte("ERROR:Invalid registration\n"))
			return
		}

		// Extract peer_id and peer_addr from first registration (all should have the same)
		var peerID, peerAddr string
		if len(regs) > 0 {
			peerID = regs[0].PeerID
			peerAddr = regs[0].PeerAddr
		}
		peerTag := peerID
		if peerTag == "" {
			peerTag = clientIP
		}
		prefix := "[register][peer=" + peerTag + "]"

		logging.Logf("%s processing registration from %s", prefix, clientIP)
		if cfg != nil && cfg.Log.Level == "debug" {
			logging.Logf("%s [debug] register message=%q", prefix, message)
		}

		// Always log parsed registrations (not just in debug mode)
		items := make([]string, 0, len(regs))
		for _, r := range regs {
			if strings.TrimSpace(r.Name) == "" || strings.TrimSpace(r.Backend) == "" {
				continue
			}
			items = append(items, fmt.Sprintf("%s->%s", strings.TrimSpace(r.Name), strings.TrimSpace(r.Backend)))
		}
		logging.Logf("%s parsed %d service(s) from %s: %s", prefix, len(items), clientIP, strings.Join(items, ","))

		if cfg != nil && cfg.Log.Level == "debug" {
			// Also log raw Registration structs
			for i, r := range regs {
				logging.Logf("%s [debug] registration[%d]: name=%q backend=%q peer_id=%q peer_addr=%q",
					prefix, i, r.Name, r.Backend, r.PeerID, r.PeerAddr)
			}
			logging.Logf("%s [debug] extracted peer_id=%q peer_addr=%q", prefix, peerID, peerAddr)
		}
		registeredCount := 0
		for _, reg := range regs {
			clientName := strings.TrimSpace(reg.Name)
			backendAddr := strings.TrimSpace(reg.Backend)
			if clientName == "" {
				continue
			}
			// Design requirement: if backend is empty, don't register (no default value)
			if backendAddr == "" {
				logging.Logf("%s skipping service %q from %s: empty backend", prefix, clientName, clientIP)
				continue
			}
			// Normalize backend address (will return empty if invalid format)
			originalBackend := backendAddr
			backendAddr = routing.NormalizeBackendAddr(backendAddr, "localhost")
			if backendAddr == "" {
				logging.Logf("%s [error] skipping service %q from %s: invalid backend format %q", prefix, clientName, clientIP, originalBackend)
				continue
			}
			// Log if backend changed during normalization
			if backendAddr != originalBackend && cfg != nil && cfg.Log.Level == "debug" {
				logging.Logf("%s [debug] backend normalized: %q -> %q", prefix, originalBackend, backendAddr)
			}
			if cfg != nil && cfg.Log.Level == "debug" {
				logging.Logf("%s [debug] registering service name=%q backend=%q peer_id=%q peer_addr=%q", prefix, clientName, backendAddr, peerID, peerAddr)
			}
			s.RegisterClientByNameWithPeerInfo(clientName, clientIP, backendAddr, conn, peerID, peerAddr)
			registeredCount++
		}
		if registeredCount > 0 {
			logging.Logf("%s success: registered %d service(s) from %s", prefix, registeredCount, clientIP)
			s.logServicesTable(cfg)

			// Acquire the connection write mutex (shared with forwardOnce) so OK/SYNC
			// lines never interleave with concurrent FORWARD commands on the same socket.
			connMu := s.getConnMu(conn)
			writeControl := func(msg string) (int, error) {
				if connMu != nil {
					connMu.Lock()
					defer connMu.Unlock()
				}
				return conn.Write([]byte(msg))
			}

			okMsg := fmt.Sprintf("OK:%d\n", registeredCount)
			n, err := writeControl(okMsg)
			if err != nil {
				logging.Logf("%s [error] failed to send OK to %s: %v", prefix, clientIP, err)
			} else if cfg != nil && cfg.Log.Level == "debug" {
				logging.Logf("%s [debug] sent OK:%d to %s (%d bytes)", prefix, registeredCount, clientIP, n)
			}

			// Send our LOCAL service list to the newly registered peer (bidirectional sync)
			// Design: Only sync local services, not services from other peers
			// This ensures Peer B and Peer C don't see each other's services
			// Send immediately after OK to ensure client receives it
			allServices := s.GetAllServicesExcept(clientIP)
			if len(allServices) > 0 {
				regs := make([]protocol.Registration, 0, len(allServices))
				localPeerID := logging.GetPeerID()
				localPeerAddr := s.getPeerBindAddr(cfg)
				for _, svc := range allServices {
					regs = append(regs, protocol.Registration{
						Name:    svc.Name,
						Backend: svc.Backend,
					})
				}
				syncMsg := protocol.FormatSyncWithPeerID(localPeerID, localPeerAddr, regs)
				logging.Logf("[sync][peer=%s] sending %d local service(s) to %s", peerTag, len(regs), clientIP)
				syncN, syncErr := writeControl(syncMsg)
				if syncErr != nil {
					logging.Logf("[sync][peer=%s] [error] failed to send SYNC to %s: %v", peerTag, clientIP, syncErr)
				} else if cfg != nil && cfg.Log.Level == "debug" {
					logging.Logf("[sync][peer=%s] [debug] sent SYNC to %s (%d bytes)", peerTag, clientIP, syncN)
				}
			}
		} else {
			logging.Logf("%s [error] registration failed from %s: no valid services", prefix, clientIP)
			connMu := s.getConnMu(conn)
			if connMu != nil {
				connMu.Lock()
			}
			_, _ = conn.Write([]byte("ERROR:No valid registrations\n"))
			if connMu != nil {
				connMu.Unlock()
			}
		}
	}

	// Process first line (must be REGISTER)
	processRegister(firstLine)

	// Get registration read timeout from config
	// Design doc: 30s timeout to detect peer offline
	readTimeout := 30 * time.Second
	if cfg != nil {
		readTimeout = cfg.GetRegistrationReadTimeout()
		if hb := cfg.GetHeartbeatInterval(); readTimeout <= hb {
			readTimeout = hb * 3
		}
	}

	// Keep reading subsequent REGISTER, SYNC, FORWARD, or DATA lines.
	// Client sends periodic heartbeat (default 10s); no separate heartbeat protocol needed.
	// DATA lines can appear on control connection when peer sends data after FORWARD command.
	for {
		conn.SetReadDeadline(time.Now().Add(readTimeout))
		line, err := reader.ReadString('\n')
		conn.SetReadDeadline(time.Time{})
		if err != nil {
			if cfg != nil && cfg.Log.Level == "debug" {
				logging.Logf("[debug] control connection closed from %s: %v", clientIP, err)
			}
			return
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		// Check if it's a DATA line (data stream on control connection)
		// This happens when peer sends data after FORWARD command on the same control connection
		if proxyID, ok := protocol.ParseDataLine(line); ok {
			logging.Logf("[data] received DATA header from %s proxy_id=%s", clientIP, proxyID)
			if cfg != nil && cfg.Log.Level == "debug" {
				logging.Logf("[debug] DATA line on control connection from %s proxy_id=%s", clientIP, proxyID)
			}
			// Find the pending DATA channel for this proxy_id
			s.pendingLock.Lock()
			ch := s.pendingData[proxyID]
			if ch != nil {
				delete(s.pendingData, proxyID)
			}
			s.pendingLock.Unlock()

			if ch != nil {
				// Peer-to-peer data transmission: reuse control connection (long connection)
				// Extract any buffered data from bufio.Reader before switching to stream mode
				logging.Logf("[data] matched proxy_id=%s from %s, switching to stream mode", proxyID, clientIP)
				if cfg != nil && cfg.Log.Level == "debug" {
					logging.Logf("[debug] DATA matched, switching to stream mode proxy_id=%s", proxyID)
				}
				// Check if bufio.Reader has buffered data that needs to be passed along
				// The reader may have already read some data beyond the DATA header line
				bufferedData := []byte(nil)
				if reader.Buffered() > 0 {
					bufferedData = make([]byte, reader.Buffered())
					n, _ := reader.Read(bufferedData)
					bufferedData = bufferedData[:n]
					if cfg != nil && cfg.Log.Level == "debug" {
						logging.Logf("[debug] extracted %d buffered bytes for proxy_id=%s", len(bufferedData), proxyID)
					}
				}
				// Create a buffered connection wrapper that includes any buffered data
				// This ensures the waiting goroutine can read all data, including what was buffered
				var dataConn net.Conn = conn
				if len(bufferedData) > 0 {
					dataConn = &proxy.BufferedConn{Conn: conn, Buf: bufferedData, Pos: 0}
					if cfg != nil && cfg.Log.Level == "debug" {
						logging.Logf("[debug] created BufferedConn with %d bytes for proxy_id=%s", len(bufferedData), proxyID)
					}
				}
				// Send the connection (with buffered data) to the waiting goroutine
				// The goroutine will read data stream directly from the connection
				ch <- dataConn
				// IMPORTANT: After sending DATA connection, we need to pause command reading
				// because the data stream will be read by the goroutine. We cannot continue
				// reading commands while data is being transmitted.
				// The control connection reading loop will continue after data transmission completes.
				// However, we cannot block here, so we continue the loop and let the goroutine
				// handle data reading. The next ReadString will block until data transmission
				// completes or times out, which is acceptable.
				continue
			} else {
				logging.Logf("[error] unexpected DATA from %s proxy_id=%s: no pending forward", clientIP, proxyID)
				if cfg != nil && cfg.Log.Level == "debug" {
					// Log all pending proxy IDs for debugging
					s.pendingLock.Lock()
					pendingIDs := make([]string, 0, len(s.pendingData))
					for id := range s.pendingData {
						pendingIDs = append(pendingIDs, id)
					}
					s.pendingLock.Unlock()
					logging.Logf("[debug] current pending proxy_ids: %v", pendingIDs)
				}
				continue
			}
		}

		// Check if it's a FORWARD command (request to forward traffic from another peer)
		// When Peer B sends FORWARD to Peer A, Peer A receives it here on the control connection
		// Peer A should then connect to local backend and establish DATA connection back to Peer B
		if strings.HasPrefix(line, protocol.CmdForward+":") {
			// Identify the requesting peer (by connection) so all logs for this
			// FORWARD can be filtered by its peer_id.
			reqPeerID := s.findPeerIDByConn(conn)
			if reqPeerID == "" {
				reqPeerID = clientIP
			}
			fwdPrefix := "[forward][peer=" + reqPeerID + "]"
			logging.Logf("%s received FORWARD command from %s", fwdPrefix, clientIP)
			if cfg != nil && cfg.Log.Level == "debug" {
				logging.Logf("%s [debug] FORWARD line=%q", fwdPrefix, strings.TrimSpace(line))
			}
			proxyID, name, backendAddr, ok := protocol.ParseForwardLine(line)
			if ok {
				logging.Logf("%s parsed proxy_id=%s name=%s backend=%s from %s", fwdPrefix, proxyID, name, backendAddr, clientIP)
				if cfg != nil && cfg.Log.Level == "debug" {
					logging.Logf("%s [debug] FORWARD parsed proxy_id=%s name=%s backend=%s", fwdPrefix, proxyID, name, backendAddr)
				}
				// Check if this service is a local service first
				// If it's local, we should forward directly to the backend
				// and establish DATA connection back to the requesting peer
				serviceClient := s.lookupServiceByName(name)

				// Resolve the requester's dial-back address (the address its proxy listener
				// is bound to). The FORWARD command arrives on the peer's *control* connection,
				// whose RemoteAddr() is an ephemeral source port the peer is NOT listening on -
				// dialing it always fails with "connection refused". The real address is the
				// PeerAddr advertised in that peer's REGISTER/SYNC and stored in the service
				// entries, so resolve it through the connection rather than falling back to it.
				sourcePeerAddr := s.findPeerAddrByConn(conn)
				if sourcePeerAddr == "" {
					// Fallback: use the control connection's remote address. This is usually
					// wrong (ephemeral port) - retain it only so we still produce a clear
					// dial error for peers that never advertised a PeerAddr.
					if conn != nil && conn.RemoteAddr() != nil {
						sourcePeerAddr = conn.RemoteAddr().String()
						if cfg != nil && cfg.Log.Level == "debug" {
							logging.Logf("%s [debug] using control connection address as peer_addr=%s (peer did not advertise a PeerAddr)", fwdPrefix, sourcePeerAddr)
						}
					}
				}

				if sourcePeerAddr == "" {
					logging.Logf("%s [error] cannot determine peer address for FORWARD proxy_id=%s name=%s", fwdPrefix, proxyID, name)
					if s.collector != nil {
						s.collector.RecordProxyError(name, "data_dial_error")
					}
					continue // Skip this FORWARD request
				}

				// Log whether service is local or remote
				serviceType := "remote"
				if serviceClient != nil && serviceClient.IP == "local" {
					serviceType = "local"
					if cfg != nil && cfg.Log.Level == "debug" {
						logging.Logf("%s [debug] FORWARD for local service name=%s backend=%s", fwdPrefix, name, backendAddr)
					}
				}

				logging.Logf("%s handling proxy_id=%s name=%s backend=%s from=%s type=%s", fwdPrefix, proxyID, name, backendAddr, sourcePeerAddr, serviceType)
				if cfg != nil && cfg.Log.Level == "debug" {
					logging.Logf("%s [debug] starting FORWARD handler proxy_id=%s name=%s peer_addr=%s", fwdPrefix, proxyID, name, sourcePeerAddr)
				}

				// Handle FORWARD request: connect to backend and establish DATA connection
				// Run in goroutine to avoid blocking the control connection
				go func() {
					defer func() {
						if r := recover(); r != nil {
							logging.Logf("%s [error] panic in handleForwardRequest proxy_id=%s name=%s err=%v", fwdPrefix, proxyID, name, r)
						}
					}()
					s.handleForwardRequestWithConn(conn, sourcePeerAddr, proxyID, name, backendAddr, reqPeerID, cfg)
				}()
			} else {
				logging.Logf("%s [error] invalid FORWARD message from %s: %q", fwdPrefix, clientIP, line)
			}
		} else if strings.HasPrefix(line, protocol.CmdSync+":") {
			// Check if it's a SYNC command (service list from peer)
			regs, ok := protocol.ParseSyncLine(line)
			if ok {
				// Pass the connection that sent the SYNC message
				s.processSync(clientIP, regs, conn, cfg)
			} else {
				syncPeerTag := s.findPeerIDByConn(conn)
				if syncPeerTag == "" {
					syncPeerTag = clientIP
				}
				logging.Logf("[sync][peer=%s] [error] invalid SYNC message from %s: %q", syncPeerTag, clientIP, line)
			}
		} else {
			// Regular REGISTER command
			processRegister(line)
		}
	}
}

// lookupServiceByName returns the service registered under name, preferring the
// clients map and falling back to a name@source scan of the services map.
// Safe for concurrent use; callers must not already hold s.mu.
func (s *ProxyServer) lookupServiceByName(name string) *types.ClientInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lookupServiceByNameLocked(name)
}

// lookupServiceByNameLocked is the lock-free implementation of lookupServiceByName.
// Callers must hold s.mu (read or write).
func (s *ProxyServer) lookupServiceByNameLocked(name string) *types.ClientInfo {
	if client, ok := s.clients[name]; ok {
		return client
	}
	// Try to find by name in services map (might be registered with peer_id)
	for key, client := range s.services {
		if client != nil && strings.HasPrefix(key, name+"@") {
			return client
		}
	}
	return nil
}

// findActiveConnForPeerLocked returns an active connection already registered for
// peerIP, or nil. Callers must hold s.mu (read or write).
func (s *ProxyServer) findActiveConnForPeerLocked(peerIP string, cfg *config.Config) net.Conn {
	for key, svc := range s.services {
		if svc != nil && svc.IP == peerIP {
			if cfg != nil && cfg.Log.Level == "debug" {
				logging.Logf("[debug] found service from peer key=%s ip=%s conn=%v connected=%t", key, svc.IP, svc.Conn != nil, svc.Connected)
			}
			if svc.Conn != nil && svc.Connected {
				if cfg != nil && cfg.Log.Level == "debug" {
					logging.Logf("[debug] using existing connection for peer_ip=%s", peerIP)
				}
				return svc.Conn
			}
		}
	}
	return nil
}

// hasServiceOnConnLocked reports whether any service is registered on conn.
// Callers must hold s.mu (read or write).
func (s *ProxyServer) hasServiceOnConnLocked(conn net.Conn) bool {
	for _, svc := range s.services {
		if svc != nil && svc.Conn == conn {
			return true
		}
	}
	return false
}

// processSync processes a SYNC command from a remote peer
// According to design document:
// 1. Peer A receives SYNC command
// 2. Update peerServices map (store Peer B's complete service list)
// 3. Also register to services map (for routing lookup)
// 4. Print full peerServices map structure
// conn is the control connection that sent the SYNC message
func (s *ProxyServer) processSync(peerIP string, regs []protocol.Registration, conn net.Conn, cfg *config.Config) {
	connInfo := "nil"
	if conn != nil {
		if conn.RemoteAddr() != nil {
			connInfo = conn.RemoteAddr().String()
		} else {
			connInfo = "no-remote-addr"
		}
	}

	// Extract peer_id from registrations
	var syncPeerID string
	if len(regs) > 0 {
		syncPeerID = regs[0].PeerID
		if syncPeerID == "" {
			logging.Logf("[sync][peer=%s] warning: peer_id is empty from %s, using IP as fallback", peerIP, peerIP)
		}
	} else {
		logging.Logf("[sync][peer=%s] warning: no registrations in SYNC from %s, cannot extract peer_id", peerIP, peerIP)
	}

	syncPeerTag := syncPeerID
	if syncPeerTag == "" {
		syncPeerTag = peerIP
	}
	syncPrefix := "[sync][peer=" + syncPeerTag + "]"
	logging.Logf("%s processing SYNC from %s count=%d", syncPrefix, peerIP, len(regs))
	if cfg != nil && cfg.Log.Level == "debug" {
		logging.Logf("%s [debug] SYNC conn=%v conn_info=%s", syncPrefix, conn != nil, connInfo)
	}

	// Use the connection that sent the SYNC message
	// This is the control connection from the peer
	peerConn := conn

	// Also try to find any active connection from this peer IP
	// This handles cases where the connection might have been registered with a different IP
	// (e.g., when connecting through a load balancer)
	if peerConn == nil {
		if cfg != nil && cfg.Log.Level == "debug" {
			logging.Logf("[debug] SYNC conn is nil, searching for peer connection peer_id=%s peer_ip=%s", syncPeerID, peerIP)
		}
		s.mu.RLock()
		peerConn = s.findActiveConnForPeerLocked(peerIP, cfg)
		s.mu.RUnlock()
	}

	// If still no connection, try to find by matching the connection's remote address
	// This handles cases where peerIP might be different from the actual connection IP
	if peerConn == nil && conn != nil {
		connRemoteIP := ""
		if tcpAddr, ok := conn.RemoteAddr().(*net.TCPAddr); ok {
			connRemoteIP = tcpAddr.IP.String()
		} else if conn.RemoteAddr() != nil {
			connRemoteIP = conn.RemoteAddr().String()
		}

		if connRemoteIP != "" && connRemoteIP != peerIP {
			if cfg != nil && cfg.Log.Level == "debug" {
				logging.Logf("[debug] trying to find connection by remote IP peerIP=%s connRemoteIP=%s", peerIP, connRemoteIP)
			}
			s.mu.RLock()
			onConn := s.hasServiceOnConnLocked(conn)
			s.mu.RUnlock()
			if onConn {
				peerConn = conn
			}
		}
	}

	if peerConn == nil {
		logging.Logf("%s [error] no connection available for SYNC from %s, services will be registered but cannot be forwarded", syncPrefix, peerIP)
		if cfg != nil && cfg.Log.Level == "debug" {
			logging.Logf("[debug] conn parameter was %v, peerIP=%s", conn != nil, peerIP)
		}
		if conn != nil {
			remoteAddr := ""
			if conn.RemoteAddr() != nil {
				remoteAddr = conn.RemoteAddr().String()
			}
			logging.Logf("[registry] DEBUG: conn.RemoteAddr()=%s", remoteAddr)
		}
	} else {
		remoteAddr := ""
		if peerConn.RemoteAddr() != nil {
			remoteAddr = peerConn.RemoteAddr().String()
		}
		logging.Logf("[registry] using connection for peer_id=%s remote_peer_addr=%s (conn=%v remote=%s)",
			syncPeerID, peerIP, peerConn != nil, remoteAddr)
	}

	// Extract peer_addr from first registration
	syncPeerAddr := ""
	if len(regs) > 0 {
		syncPeerAddr = regs[0].PeerAddr
	}

	// Step 1: Update peerServices map (store Peer B's complete service list and connection info)
	// Also store by connection's RemoteAddr IP if different from peerIP (for load balancer scenarios)
	//
	// Hold the write lock across the whole peerServices mutation and the Step 2
	// registration below: registerLocked writes s.services and s.clients, so the two
	// updates must form one atomic block (and must not re-acquire mu).
	s.mu.Lock()

	peerSvc, exists := s.peerServices[peerIP]
	if !exists {
		peerSvc = &types.PeerServices{
			PeerIP:   peerIP,
			Services: make(map[string]*types.ServiceInfo),
			LastSync: time.Now().Unix(),
		}
		s.peerServices[peerIP] = peerSvc
	}
	// Update peer connection information (PeerID, PeerAddr, Conn)
	// This allows us to find peer's bind address when receiving FORWARD requests
	// If connection changed, update it (old connection should be closed by peer)
	if peerSvc.Conn != peerConn {
		if peerSvc.Conn != nil && peerConn != nil {
			if cfg != nil && cfg.Log.Level == "debug" {
				logging.Logf("[debug] peer connection changed peer_id=%s peer_ip=%s", syncPeerID, peerIP)
			}
		}
		peerSvc.Conn = peerConn
	}
	peerSvc.PeerID = syncPeerID
	peerSvc.PeerAddr = syncPeerAddr

	// Also store by connection's RemoteAddr IP if different from peerIP
	// This handles cases where peer connects through a load balancer
	if peerConn != nil && peerConn.RemoteAddr() != nil {
		connRemoteIP := ""
		if tcpAddr, ok := peerConn.RemoteAddr().(*net.TCPAddr); ok {
			connRemoteIP = tcpAddr.IP.String()
		} else {
			// Extract IP from address string (format: "ip:port")
			addrStr := peerConn.RemoteAddr().String()
			if idx := strings.LastIndex(addrStr, ":"); idx > 0 {
				connRemoteIP = addrStr[:idx]
			}
		}
		if connRemoteIP != "" && connRemoteIP != peerIP {
			if cfg != nil && cfg.Log.Level == "debug" {
				logging.Logf("[debug] storing peerServices by conn RemoteAddr IP=%s (peerIP=%s)", connRemoteIP, peerIP)
			}
			// Store the same peerSvc under both keys for lookup flexibility
			s.peerServices[connRemoteIP] = peerSvc
		}
	}

	// Update services map in peerServices (complete replacement)
	peerSvc.Services = make(map[string]*types.ServiceInfo)
	for _, reg := range regs {
		name := strings.TrimSpace(reg.Name)
		backend := strings.TrimSpace(reg.Backend)
		if name == "" || backend == "" {
			continue
		}
		peerSvc.Services[name] = &types.ServiceInfo{
			Name:        name,
			BackendAddr: backend,
			SourcePeer:  peerIP,
		}
	}
	peerSvc.LastSync = time.Now().Unix()
	syncCount := len(peerSvc.Services)

	// Step 2: Also register to services map (for routing lookup)
	// This allows the service to be found during routing
	for _, reg := range regs {
		name := strings.TrimSpace(reg.Name)
		backend := strings.TrimSpace(reg.Backend)
		if name == "" || backend == "" {
			continue
		}
		if cfg != nil && cfg.Log.Level == "debug" {
			logging.Logf("[debug] registering synced service name=%q backend=%q from=%s",
				name, backend, peerIP)
		}
		s.registerClientLocked(name, peerIP, backend, peerConn, syncPeerID, syncPeerAddr)
	}
	s.mu.Unlock()

	logging.Logf("%s updated %d service(s) from %s", syncPrefix, syncCount, peerIP)

	// Step 3: Print full peerServices map structure
	// Design doc requirement: print complete peerServices map structure
	s.logPeerServicesMap()
}

// findPeerIDByConn finds the peer_id of the peer that owns this control connection.
// Returns empty string if the connection is not associated with any registered peer.
func (s *ProxyServer) findPeerIDByConn(conn net.Conn) string {
	if conn == nil {
		return ""
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Prefer peerServices: it holds the advertised peer_id for the connection.
	for _, peerSvc := range s.peerServices {
		if peerSvc != nil && peerSvc.Conn == conn && peerSvc.PeerID != "" {
			return peerSvc.PeerID
		}
	}
	// Fall back to any service registered on this connection.
	for _, client := range s.services {
		if client != nil && client.Conn == conn {
			if client.PeerID != "" {
				return client.PeerID
			}
		}
	}
	return ""
}

// handleForwardRequestWithConn handles a FORWARD from a remote peer: dial local backend,
// then open a dedicated DATA TCP connection to the requesting peer's advertised bind
// address (REGISTER/SYNC peer_addr) and bridge. This matches forwardOnce on the initiator,
// which waits for DATA:proxy_id on a new connection to its listener — not on the control line.
// reqPeerID is the requesting peer's ID, used only to tag log lines.
func (s *ProxyServer) handleForwardRequestWithConn(controlConn net.Conn, requesterPeerAddr, proxyID, name, backendAddr, reqPeerID string, cfg *config.Config) {
	if reqPeerID == "" {
		reqPeerID = "-"
	}
	prefix := "[forward][peer=" + reqPeerID + "]"
	logging.Logf("%s handling proxy_id=%s name=%s backend=%s data_peer=%s", prefix, proxyID, name, backendAddr, requesterPeerAddr)
	if cfg != nil && cfg.Log.Level == "debug" {
		controlRemote := ""
		if controlConn != nil && controlConn.RemoteAddr() != nil {
			controlRemote = controlConn.RemoteAddr().String()
		}
		logging.Logf("%s [debug] FORWARD request control_remote=%s data_dial=%s", prefix, controlRemote, requesterPeerAddr)
	}

	dialTimeout := 5 * time.Second
	if cfg != nil {
		dialTimeout = cfg.GetDialTimeout()
	}
	if cfg != nil && cfg.Log.Level == "debug" {
		logging.Logf("[debug] FORWARD handler started proxy_id=%s dial_timeout=%s", proxyID, dialTimeout)
	}

	if strings.TrimSpace(requesterPeerAddr) == "" {
		logging.Logf("%s [error] requester peer address empty, cannot open DATA channel proxy_id=%s name=%s", prefix, proxyID, name)
		if s.collector != nil {
			s.collector.RecordProxyError(name, "data_dial_error")
		}
		return
	}

	// Step 1: Connect to local backend
	logging.Logf("%s connecting to backend proxy_id=%s backend=%s", prefix, proxyID, backendAddr)
	startBackendDial := time.Now()
	backendConn, err := net.DialTimeout("tcp", backendAddr, dialTimeout)
	backendDialDuration := time.Since(startBackendDial)
	if err != nil {
		logging.Logf("%s [error] backend dial failed proxy_id=%s backend=%s err=%v duration=%s", prefix, proxyID, backendAddr, err, backendDialDuration)
		if s.collector != nil {
			s.collector.RecordProxyError(name, "backend_dial_error")
		}
		return
	}
	defer backendConn.Close()
	logging.Logf("%s backend connected proxy_id=%s backend=%s duration=%s", prefix, proxyID, backendAddr, backendDialDuration)
	if cfg != nil && cfg.Log.Level == "debug" {
		logging.Logf("%s [debug] backend connected local=%s", prefix, backendConn.LocalAddr())
	}

	// Step 2: Dial the requesting peer's proxy listener; first line must be DATA:proxy_id
	logging.Logf("%s [data] dialing DATA channel proxy_id=%s to requester=%s", prefix, proxyID, requesterPeerAddr)
	dataConn, err := net.DialTimeout("tcp", requesterPeerAddr, dialTimeout)
	if err != nil {
		logging.Logf("%s [error] DATA dial failed proxy_id=%s requester=%s err=%v", prefix, proxyID, requesterPeerAddr, err)
		if s.collector != nil {
			s.collector.RecordProxyError(name, "data_dial_error")
		}
		return
	}
	defer dataConn.Close()

	dataHeader := protocol.FormatData(proxyID)
	if _, err := dataConn.Write([]byte(dataHeader)); err != nil {
		logging.Logf("%s [error] DATA header send failed proxy_id=%s err=%v", prefix, proxyID, err)
		if s.collector != nil {
			s.collector.RecordProxyError(name, "data_header_error")
		}
		return
	}
	if cfg != nil && cfg.Log.Level == "debug" {
		logging.Logf("%s [debug] DATA header sent on dedicated conn proxy_id=%s header=%q", prefix, proxyID, strings.TrimSpace(dataHeader))
	}

	logging.Logf("%s bridge started proxy_id=%s name=%s backend=%s", prefix, proxyID, name, backendAddr)

	// Step 3: Bridge DATA connection <-> local backend
	var bytesToPeer, bytesToBackend int64
	errCh := make(chan error, 2)

	go func() {
		n, e := io.Copy(dataConn, backendConn) // backend -> requesting peer
		bytesToPeer = n
		if cfg != nil && cfg.Log.Level == "debug" {
			logging.Logf("%s [debug] backend->peer done proxy_id=%s bytes=%d err=%v", prefix, proxyID, n, e)
		}
		if tcpConn, ok := dataConn.(*net.TCPConn); ok {
			tcpConn.CloseWrite()
		}
		errCh <- e
	}()

	go func() {
		n, e := io.Copy(backendConn, dataConn) // requesting peer -> backend
		bytesToBackend = n
		if cfg != nil && cfg.Log.Level == "debug" {
			logging.Logf("%s [debug] peer->backend done proxy_id=%s bytes=%d err=%v", prefix, proxyID, n, e)
		}
		if tcpConn, ok := backendConn.(*net.TCPConn); ok {
			tcpConn.CloseWrite()
		}
		errCh <- e
	}()

	// Wait for both directions to complete
	err1 := <-errCh
	err2 := <-errCh

	logging.Logf("%s bridge completed proxy_id=%s name=%s bytes_to_peer=%d bytes_to_backend=%d", prefix, proxyID, name, bytesToPeer, bytesToBackend)
	if cfg != nil && cfg.Log.Level == "debug" {
		logging.Logf("%s [debug] bridge errors err1=%v err2=%v", prefix, err1, err2)
	}

	// Return first non-nil error
	if err1 != nil && err1 != io.EOF {
		logging.Logf("%s [error] forward failed proxy_id=%s name=%s err=%v", prefix, proxyID, name, err1)
		if s.collector != nil {
			s.collector.RecordProxyError(name, "forward_io_error")
		}
		return
	}
	if err2 != nil && err2 != io.EOF {
		logging.Logf("%s [error] forward failed proxy_id=%s name=%s err=%v", prefix, proxyID, name, err2)
		if s.collector != nil {
			s.collector.RecordProxyError(name, "forward_io_error")
		}
		return
	}

	logging.Logf("%s completed proxy_id=%s name=%s", prefix, proxyID, name)
	if s.collector != nil {
		s.collector.RecordForwardCommand(name)
	}
}

// getPeerBindAddr returns this peer's address for other peers to connect (for DATA connections)
// Design: Each peer can configure LOCAL_PEER_ADDR as its external address
// Priority: LOCAL_PEER_ADDR (config) > POD_IP:port > hostname:port > bind_addr
func (s *ProxyServer) getPeerBindAddr(cfg *config.Config) string {
	bindAddr := ":6443"
	if cfg != nil && cfg.Peer.BindAddr != "" {
		bindAddr = cfg.Peer.BindAddr
	}

	// Extract port
	_, port, err := net.SplitHostPort(bindAddr)
	if err != nil {
		port = "6443"
	}

	// Priority 1: LOCAL_PEER_ADDR (explicitly configured local address)
	// Design doc: "每个 Peer 都可能有一个配置，用于提供给其他 Peer 连接到自己"
	// Can be LoadBalancer, Service name, or direct IP
	if cfg != nil && cfg.Peer.LocalPeerAddr != "" {
		localAddr := cfg.Peer.LocalPeerAddr
		// Ensure LOCAL_PEER_ADDR has port, add if missing
		if !strings.Contains(localAddr, ":") {
			localAddr = net.JoinHostPort(localAddr, port)
			logging.Logf("[server] LOCAL_PEER_ADDR missing port, added: %s", localAddr)
		}
		logging.Logf("[server] using LOCAL_PEER_ADDR as peer_addr: %s", localAddr)
		return localAddr
	}

	// Priority 2: POD_IP:port (Kubernetes)
	podIP := os.Getenv("POD_IP")
	if podIP != "" {
		addr := net.JoinHostPort(podIP, port)
		logging.Logf("[server] using POD_IP as peer_addr: %s", addr)
		return addr
	}

	// Priority 3: Hostname resolution
	hostname := os.Getenv("HOSTNAME")
	if hostname == "" {
		hostname, _ = os.Hostname()
	}

	if hostname != "" {
		ips, err := net.LookupHost(hostname)
		if err == nil && len(ips) > 0 {
			addr := net.JoinHostPort(ips[0], port)
			logging.Logf("[server] using hostname IP as peer_addr: %s", addr)
			return addr
		}
		addr := net.JoinHostPort(hostname, port)
		logging.Logf("[server] using hostname as peer_addr: %s", addr)
		return addr
	}

	logging.Logf("[server] using bind_addr as peer_addr (fallback): %s", bindAddr)
	return bindAddr
}

// findPeerAddrByConn finds the peer's real bind address by connection
// Returns the PeerAddr stored during registration, not the connection's RemoteAddr
func (s *ProxyServer) findPeerAddrByConn(conn net.Conn) string {
	if conn == nil {
		logging.Logf("[server] findPeerAddrByConn: conn is nil")
		return ""
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	connRemote := "unknown"
	if conn.RemoteAddr() != nil {
		connRemote = conn.RemoteAddr().String()
	}

	logging.Logf("[server] findPeerAddrByConn: searching for conn=%v, total_services=%d total_peers=%d", connRemote, len(s.services), len(s.peerServices))

	// Debug: print all services to see what's registered
	for key, client := range s.services {
		if client == nil {
			continue
		}
		connMatch := "no"
		if client.Conn == conn {
			connMatch = "YES"
		}
		connInfo := "nil"
		if client.Conn != nil && client.Conn.RemoteAddr() != nil {
			connInfo = client.Conn.RemoteAddr().String()
		}
		logging.Logf("[server] findPeerAddrByConn: service key=%s peer_id=%s peer_addr=%s ip=%s conn=%s match=%s",
			key, client.PeerID, client.PeerAddr, client.IP, connInfo, connMatch)
	}

	// Debug: print all peers in peerServices map
	for peerIP, peerSvc := range s.peerServices {
		if peerSvc != nil {
			connInfo := "nil"
			if peerSvc.Conn != nil && peerSvc.Conn.RemoteAddr() != nil {
				connInfo = peerSvc.Conn.RemoteAddr().String()
			}
			connMatch := "no"
			if peerSvc.Conn == conn {
				connMatch = "YES"
			}
			logging.Logf("[server] findPeerAddrByConn: peer peer_ip=%s peer_id=%s peer_addr=%s conn=%s match=%s",
				peerIP, peerSvc.PeerID, peerSvc.PeerAddr, connInfo, connMatch)
		}
	}

	// First try: find from peerServices map by connection (most reliable)
	// peerServices map now stores Conn directly, so we can match by connection
	for peerIP, peerSvc := range s.peerServices {
		if peerSvc != nil && peerSvc.Conn == conn {
			if peerSvc.PeerAddr != "" {
				logging.Logf("[server] findPeerAddrByConn: FOUND from peerServices by conn peer_ip=%s peer_id=%s peer_addr=%s",
					peerIP, peerSvc.PeerID, peerSvc.PeerAddr)
				return peerSvc.PeerAddr
			}
		}
	}

	// Second try: find any service registered with this connection
	for key, client := range s.services {
		if client == nil {
			continue
		}

		// Check if this is the same connection
		if client.Conn == conn {
			logging.Logf("[server] findPeerAddrByConn: FOUND MATCH key=%s peer_id=%s peer_addr=%s ip=%s", key, client.PeerID, client.PeerAddr, client.IP)
			// If this is a local service, it means the connection is from a local client, not a peer
			// This shouldn't happen for FORWARD commands, but if it does, we should handle it
			if client.IP == "local" {
				logging.Logf("[server] findPeerAddrByConn: WARNING - matched local service, this connection is not from a peer. This should not happen for FORWARD commands.")
				// Return empty to indicate we couldn't find the peer address
				return ""
			}
			if client.PeerAddr != "" {
				logging.Logf("[server] found peer_addr=%s (peer_id=%s) for conn=%v", client.PeerAddr, client.PeerID, connRemote)
				return client.PeerAddr
			} else {
				logging.Logf("[server] WARNING: peer_addr is EMPTY for key=%s (peer_id=%s), this will cause DATA connection to fail", key, client.PeerID)
			}
		}
	}

	// Fallback: try to find by connection's remote IP address
	// This handles cases where the connection might not match exactly (e.g., reconnection)
	if conn != nil {
		remoteAddr := conn.RemoteAddr()
		if remoteAddr != nil {
			remoteIP := ""
			if tcpAddr, ok := remoteAddr.(*net.TCPAddr); ok {
				remoteIP = tcpAddr.IP.String()
			} else {
				// Extract IP from address string (format: "ip:port")
				addrStr := remoteAddr.String()
				if idx := strings.LastIndex(addrStr, ":"); idx > 0 {
					remoteIP = addrStr[:idx]
				}
			}
			if remoteIP != "" {
				// First try: find from peerServices map by IP (most reliable)
				// peerServices map now stores PeerAddr directly, so we can use it
				if peerSvc, exists := s.peerServices[remoteIP]; exists && peerSvc != nil {
					if peerSvc.PeerAddr != "" {
						return peerSvc.PeerAddr
					}
				}

				// Second try: find any service from this peer IP (not local services, as they don't have PeerAddr)
				// This helps when the requested service is local (ip=local) but we need the peer's bind address
				// The peer that sent FORWARD should have registered other services via SYNC, which have PeerAddr
				for _, client := range s.services {
					if client == nil {
						continue
					}
					// Check if IP matches (for remote services, IP is the peer's IP)
					// Exclude local services as they don't have PeerAddr
					if client.IP == remoteIP && client.IP != "local" && client.PeerAddr != "" {
						return client.PeerAddr
					}
				}
			}
		}
	}

	logging.Logf("[server] ERROR: peer_addr not found for conn=%v, will use RemoteAddr as fallback (this will likely fail)", connRemote)
	return ""
}
