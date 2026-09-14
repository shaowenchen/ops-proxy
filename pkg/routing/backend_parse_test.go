package routing

import "testing"

func TestNormalizeBackendAddr(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"host:port kept", "backend.local:8080", "backend.local:8080"},
		{"bare hostname gets :80", "backend.local", "backend.local:80"},
		{"empty stays empty", "", ""},
		{"bare port is rejected", "6443", ""},
		{"missing host is rejected", ":6443", ""},
		{"whitespace trimmed", "  backend.local:80  ", "backend.local:80"},
		{"ip:port kept", "10.1.2.3:6379", "10.1.2.3:6379"},
		// SplitHostPort does not validate the port, so these must be caught here
		// rather than surfacing as a dial failure later.
		{"blank port rejected", "host:", ""},
		{"non-numeric port rejected", "host:abc", ""},
		{"port zero rejected", "host:0", ""},
		{"negative port rejected", "host:-1", ""},
		{"out-of-range port rejected", "host:99999", ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := NormalizeBackendAddr(tc.in, ""); got != tc.want {
				t.Errorf("NormalizeBackendAddr(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestParseBackendAddrString(t *testing.T) {
	cases := []struct {
		name        string
		in          string
		defaultName string
		want        []BackendConfig
	}{
		{
			name: "domain:port maps name to domain",
			in:   "mycluster.kubernetes.lb:6443",
			want: []BackendConfig{{Name: "mycluster.kubernetes.lb", Address: "mycluster.kubernetes.lb:6443"}},
		},
		{
			name: "name:host:port",
			in:   "myapp:myapp.default.svc.cluster.local:80",
			want: []BackendConfig{{Name: "myapp", Address: "myapp.default.svc.cluster.local:80"}},
		},
		{
			name: "name:ip:port",
			in:   "redis:127.0.0.1:6379",
			want: []BackendConfig{{Name: "redis", Address: "127.0.0.1:6379"}},
		},
		{
			name: "name:port expands to name:port",
			in:   "mycluster:6443",
			want: []BackendConfig{{Name: "mycluster", Address: "mycluster:6443"}},
		},
		{
			name: "name:host defaults port 80",
			in:   "myapp:backend.local",
			want: []BackendConfig{{Name: "myapp", Address: "backend.local:80"}},
		},
		{
			name:        "no colon uses defaultName",
			in:          "backend.local",
			defaultName: "fallback",
			want:        []BackendConfig{{Name: "fallback", Address: "backend.local"}},
		},
		{
			name: "multiple entries",
			in:   "a:10.0.0.1:80,b:10.0.0.2:81",
			want: []BackendConfig{{Name: "a", Address: "10.0.0.1:80"}, {Name: "b", Address: "10.0.0.2:81"}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ParseBackendAddrString(tc.in, tc.defaultName)
			if len(got) != len(tc.want) {
				t.Fatalf("ParseBackendAddrString(%q) returned %d entries %#v, want %d %#v",
					tc.in, len(got), got, len(tc.want), tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Errorf("entry %d = %#v, want %#v", i, got[i], tc.want[i])
				}
			}
		})
	}
}

func TestParseBackendAddrStringEmptyInputs(t *testing.T) {
	for _, in := range []string{"", "   ", ",", ",,", "  ,  "} {
		if got := ParseBackendAddrString(in, "def"); len(got) != 0 {
			t.Errorf("ParseBackendAddrString(%q) = %#v, want empty", in, got)
		}
	}
}

func TestParseBackendAddrStringSkipsEmptyBackend(t *testing.T) {
	// "name:" has a name but no backend - it must be skipped, not defaulted.
	got := ParseBackendAddrString("name:", "def")
	if len(got) != 0 {
		t.Errorf("got %#v, want empty (empty backend must be skipped)", got)
	}
}

func TestParseBackendAddrStringIPv6(t *testing.T) {
	// Naive splitting at the first colon mangled IPv6: "[::1]:18081" used to
	// yield name="[" and backend=":1]:18081", so the service registered under a
	// name no Host/SNI could ever match.
	cases := []struct {
		name string
		in   string
		want []BackendConfig
	}{
		{
			// The name is stored unbracketed so it matches what NormalizeHost
			// derives from a "Host: [::1]:18081" request header.
			name: "bracketed ipv6 as address only",
			in:   "[::1]:18081",
			want: []BackendConfig{{Name: "::1", Address: "[::1]:18081"}},
		},
		{
			name: "name with bracketed ipv6 backend",
			in:   "svc:[2001:db8::1]:80",
			want: []BackendConfig{{Name: "svc", Address: "[2001:db8::1]:80"}},
		},
		{
			name: "mixed ipv6 and hostname",
			in:   "a:[::1]:80,b:backend.local:81",
			want: []BackendConfig{{Name: "a", Address: "[::1]:80"}, {Name: "b", Address: "backend.local:81"}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ParseBackendAddrString(tc.in, "")
			if len(got) != len(tc.want) {
				t.Fatalf("ParseBackendAddrString(%q) = %#v, want %#v", tc.in, got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Errorf("entry %d = %#v, want %#v", i, got[i], tc.want[i])
				}
			}
		})
	}
}
