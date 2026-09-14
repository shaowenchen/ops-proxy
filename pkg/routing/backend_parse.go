package routing

import (
	"net"
	"strconv"
	"strings"
)

func isPortNumber(s string) bool {
	port, err := strconv.Atoi(s)
	return err == nil && port > 0 && port < 65536
}

// NormalizeBackendAddr normalizes backend address format.
// - If address is only a port number (e.g., "6443"), prepend defaultHost.
// - If address is hostname without port, append ":80".
// Returns normalized address in "host:port" format.
// Design requirement: if addr is empty or invalid, return empty (no default value)
func NormalizeBackendAddr(addr string, defaultHost string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return ""  // Design requirement: no default value
	}

	// Check if address contains a colon (host:port format)
	if strings.Contains(addr, ":") {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			// Invalid format (e.g., "name:host:port" with multiple colons)
			// Design requirement: don't use default value, return empty
			return ""
		}
		if host == "" {
			// Only port provided (e.g., ":6443")
			// Design requirement: don't use default value, return empty
			return ""
		}
		// SplitHostPort accepts any port string, so validate it here: without
		// this, "host:abc", "host:" and "host:99999" register successfully and
		// only fail later at dial time, which is much harder to diagnose.
		if !isPortNumber(port) {
			return ""
		}
		return net.JoinHostPort(host, port)
	}

	// No colon, check if it's a valid port number
	if isPortNumber(addr) {
		// Only port without host - invalid for remote backend
		// Design requirement: don't use default value, return empty
		return ""
	}

	// Not a port, treat as hostname and use default port
	return net.JoinHostPort(addr, "80")
}

// ParseBackendAddrString parses the comma-separated service address string format (SERVICE_ADDR).
//
// Supported formats (comma-separated):
//  1) domain:port              -> name=domain, backend=domain:port (e.g., "example-cluster.example.com:6443")
//  2) name:host:port           -> name=name, backend=host:port (e.g., "example-app:example-app.default.svc.cluster.local:80")
//  3) name:ip:port             -> name=name, backend=ip:port (e.g., "example-redis:127.0.0.1:6379")
//
// If an item has no ":" (legacy fallback), defaultName is used as the routing name.
// splitNameBackend splits a SERVICE_ADDR entry into its name and backend parts.
//
// The split point is the first colon that is not inside a bracketed IPv6
// literal. Splitting naively at the first colon mangles IPv6 addresses:
// "[::1]:18081" would yield name="[" and backend=":1]:18081", silently
// registering a service whose name can never match a Host/SNI.
//
// found reports whether a separator was present at all, which distinguishes
// "backend.local" (no separator; the entry is itself the address) from
// "name:" (a separator with an empty backend, which must be rejected).
func splitNameBackend(part string) (name, backend string, found bool) {
	depth := 0
	for i := 0; i < len(part); i++ {
		switch part[i] {
		case '[':
			depth++
		case ']':
			if depth > 0 {
				depth--
			}
		case ':':
			if depth == 0 {
				return strings.TrimSpace(part[:i]), strings.TrimSpace(part[i+1:]), true
			}
		}
	}
	return strings.TrimSpace(part), "", false
}

func ParseBackendAddrString(s string, defaultName string) []BackendConfig {
	out := make([]BackendConfig, 0)
	if strings.TrimSpace(s) == "" {
		return out
	}

	parts := strings.Split(s, ",")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}

		name, backend, found := splitNameBackend(part)
		if !found {
			// No separator: the entry is itself the address, named by defaultName.
			out = append(out, BackendConfig{
				Name:    strings.TrimSpace(defaultName),
				Address: part,
			})
			continue
		}
		if name == "" {
			name = strings.TrimSpace(defaultName)
		}

		// Design requirement: if backend is empty, skip (don't add default value)
		if backend == "" {
			continue  // Skip this entry
		}
		
		// Case 1: name:port => name:port
		if !strings.Contains(backend, ":") && isPortNumber(backend) {
			backend = net.JoinHostPort(unbracket(name), backend)
		} else if !strings.Contains(backend, ":") {
			// Case 2: name:host => host:80
			backend = net.JoinHostPort(backend, "80")
		}

		out = append(out, BackendConfig{
			Name:    unbracket(name),
			Address: backend,
		})
	}

	return out
}

// unbracket strips the surrounding brackets from an IPv6 literal.
//
// Host/SNI values are normalized the same way (see proxy.NormalizeHost), so a
// service registered as "[::1]" is looked up by the name "::1".
func unbracket(host string) string {
	if len(host) >= 2 && strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		return host[1 : len(host)-1]
	}
	return host
}

