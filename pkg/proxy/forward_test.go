package proxy

import "testing"

// TestDetectProtocolAndRouteShortInputDoesNotPanic is the regression test for a
// remotely-triggerable process crash.
//
// The original code capped `method` at 7 bytes and then sliced it at fixed
// offsets (method[:6], method[:7]) guarded only by len(method) >= 3. Any short
// first packet took the whole process down - and not just malformed ones:
// "PUT" (3 bytes) and "HEAD" (4 bytes) are valid HTTP methods, so an ordinary
// client could abort the proxy and disconnect every peer. The handler had no
// recover(), so the panic was fatal.
func TestDetectProtocolAndRouteShortInputDoesNotPanic(t *testing.T) {
	inputs := [][]byte{
		[]byte("AAAA"),
		[]byte("AAAAA"),
		[]byte("AAAAAA"),
		[]byte("PUT"),
		[]byte("HEAD"),
		[]byte("GET"),
		[]byte("DELETE"),
		[]byte("OPTIONS"),
		[]byte("CONNECT"),
		[]byte("PATCH"),
		[]byte("TRACE"),
		[]byte("A"),
		[]byte(""),
		{0x16, 0x03, 0x01, 0x00},
		{0x16, 0x03},
		{0x16},
	}

	for _, in := range inputs {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("DetectProtocolAndRoute(%.32q) panicked: %v", in, r)
				}
			}()
			_, _ = DetectProtocolAndRoute(in, func() string { return "" }, extractHostPlain, extractSNIPlain)
		}()
	}
}

// helpers mirroring the closures handleProxyConnectionFromInitial builds.
func extractHostPlain(data []byte) string { return ExtractHostFromHTTP(data) }
func extractSNIPlain(data []byte) string  { return ExtractSNI(data) }

// TestDetectProtocolAndRouteClassifiesHTTPMethods pins that real methods are
// still recognised as HTTP after the HasPrefix rewrite.
func TestDetectProtocolAndRouteClassifiesHTTPMethods(t *testing.T) {
	for _, method := range []string{"GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS", "PATCH", "TRACE"} {
		req := []byte(method + " / HTTP/1.1\r\nHost: svc.example.com\r\n\r\n")

		protocol, name := DetectProtocolAndRoute(req, func() string { return "" }, extractHostPlain, extractSNIPlain)

		if protocol != "http" {
			t.Errorf("%s: protocol = %q, want %q", method, protocol, "http")
		}
		if name != "svc.example.com" {
			t.Errorf("%s: name = %q, want %q", method, name, "svc.example.com")
		}
	}
}

func TestDetectProtocolAndRouteConnect(t *testing.T) {
	req := []byte("CONNECT svc.example.com:443 HTTP/1.1\r\n\r\n")

	protocol, name := DetectProtocolAndRoute(req, func() string { return "" }, extractHostPlain, extractSNIPlain)

	if protocol != "http_connect" {
		t.Errorf("protocol = %q, want %q", protocol, "http_connect")
	}
	if name != "svc.example.com" {
		t.Errorf("name = %q, want %q", name, "svc.example.com")
	}
}

func TestDetectProtocolAndRouteFallsBackToTCP(t *testing.T) {
	// Non-HTTP, non-TLS payload classified as raw TCP; there is no default
	// client, so the name stays empty and the caller returns an error.
	payload := []byte{0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07}

	protocol, name := DetectProtocolAndRoute(payload, func() string { return "" }, extractHostPlain, extractSNIPlain)

	if protocol != "tcp" {
		t.Errorf("protocol = %q, want %q", protocol, "tcp")
	}
	if name != "" {
		t.Errorf("name = %q, want empty (no default client)", name)
	}
}

// TestNormalizeHost covers port stripping and canonicalization for the Host and
// SNI routing paths.
//
// The original code stripped the port by cutting at the first colon, which
// wrecked IPv6 literals: "[::1]:6443" became "[" and "[2001:db8::1]:8080"
// became "[2001", so those requests silently failed to route.
func TestNormalizeHost(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"example.com", "example.com"},
		{"example.com:6443", "example.com"},
		{"example.com.", "example.com"},
		{"example.com.:6443", "example.com"},
		{"  example.com:80  ", "example.com"},
		{"10.0.0.1:8080", "10.0.0.1"},
		// IPv6 literals - the cases that used to be truncated.
		{"[::1]:6443", "::1"},
		{"[2001:db8::1]:8080", "2001:db8::1"},
		{"[fe80::1]", "fe80::1"},
		{"::1", "::1"},
		{"", ""},
		{"   ", ""},
	}

	for _, tc := range cases {
		if got := NormalizeHost(tc.in); got != tc.want {
			t.Errorf("NormalizeHost(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestExtractHostFromHTTPWithIPv6(t *testing.T) {
	cases := []struct {
		req  string
		want string
	}{
		{"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n", "example.com"},
		{"GET / HTTP/1.1\r\nHost: example.com:6443\r\n\r\n", "example.com"},
		{"GET / HTTP/1.1\r\nHost: [::1]:6443\r\n\r\n", "::1"},
		{"GET / HTTP/1.1\r\nHost: [2001:db8::1]:8080\r\n\r\n", "2001:db8::1"},
		{"GET / HTTP/1.1\r\nHost: example.com:80, other.com\r\n\r\n", "example.com"},
		{"GET / HTTP/1.1\r\nhost: EXAMPLE.COM:80\r\n\r\n", "EXAMPLE.COM"},
		{"GET / HTTP/1.1\r\nX-Other: 1\r\n\r\n", ""},
	}

	for _, tc := range cases {
		got := ExtractHostFromHTTP([]byte(tc.req))
		if got != tc.want {
			t.Errorf("ExtractHostFromHTTP(%q) = %q, want %q", tc.req, got, tc.want)
		}
	}
}
