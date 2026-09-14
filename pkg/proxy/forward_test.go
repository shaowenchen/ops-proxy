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
