package protocol

import (
	"reflect"
	"testing"
)

func reg(name, backend string) Registration {
	return Registration{Name: name, Backend: backend}
}

func TestFormatRegisterWithPeerIDRoundTrip(t *testing.T) {
	regs := []Registration{reg("myapp", "myapp.default.svc.cluster.local:80"), reg("redis", "127.0.0.1:6379")}

	line := FormatRegisterWithPeerID("peer-a", "10.0.1.2:6443", regs)

	got, ok := ParseRegisterLine(line)
	if !ok {
		t.Fatalf("ParseRegisterLine(%q) ok=false, want true", line)
	}
	want := []Registration{
		{Name: "myapp", Backend: "myapp.default.svc.cluster.local:80", PeerID: "peer-a", PeerAddr: "10.0.1.2:6443"},
		{Name: "redis", Backend: "127.0.0.1:6379", PeerID: "peer-a", PeerAddr: "10.0.1.2:6443"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("round trip mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestFormatSyncWithPeerIDRoundTrip(t *testing.T) {
	regs := []Registration{reg("svc", "10.0.0.1:8080")}

	line := FormatSyncWithPeerID("peer-b", "192.168.1.5:6443", regs)

	got, ok := ParseSyncLine(line)
	if !ok {
		t.Fatalf("ParseSyncLine(%q) ok=false, want true", line)
	}
	want := []Registration{{Name: "svc", Backend: "10.0.0.1:8080", PeerID: "peer-b", PeerAddr: "192.168.1.5:6443"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("round trip mismatch\n got: %#v\nwant: %#v", got, want)
	}
}

func TestParseRegisterLineOldFormatIsAmbiguous(t *testing.T) {
	// KNOWN BUG, documented rather than asserted-correct.
	//
	// design/protocol.md defines the legacy wire format as
	// "REGISTER:name1:backend1,..." (one colon), but a backend is always
	// host:port, so a real legacy line carries two colons:
	// "REGISTER:myapp:myapp.svc:80". That is structurally identical to the
	// "medium" format "REGISTER:peer_id:name:backend" - the two cannot be told
	// apart. ParseRegisterLine prefers the medium reading, so a legacy
	// REGISTER is decoded as name="myapp.svc", backend="80".
	//
	// Impact today is low: FormatRegisterWithPeerID only falls back to the
	// legacy form when peerID or peerAddr is empty, and both are always
	// populated (GetPeerID never returns "", getPeerBindAddr always returns an
	// address), and nothing in this codebase emits the medium form. So this
	// only bites when interoperating with a peer that speaks true legacy
	// format. Fixing it means picking one reading for the ambiguous 2-colon
	// case, which is a wire-compatibility decision - see the report.
	//
	// This test pins the CURRENT behavior so a future change is a deliberate one.
	got, ok := ParseRegisterLine("REGISTER:myapp:myapp.svc:80\n")
	if !ok {
		t.Fatal("ok=false, want true")
	}
	want := []Registration{{Name: "myapp.svc", Backend: "80", PeerID: "myapp"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("legacy REGISTER parsing changed: got %#v, want %#v\n"+
			"If this was intentional, confirm the 2-colon ambiguity was resolved deliberately.", got, want)
	}
}

func TestParseRegisterLineRejectsWrongPrefix(t *testing.T) {
	for _, line := range []string{"SYNC:a:b\n", "FORWARD:1:2:3\n", "DATA:123\n", "", "garbage"} {
		if _, ok := ParseRegisterLine(line); ok {
			t.Errorf("ParseRegisterLine(%q) ok=true, want false", line)
		}
	}
}

func TestParseForwardLineBackendWithColons(t *testing.T) {
	// backend_addr is host:port, so the 4th SplitN field must retain its colon.
	proxyID, name, backend, ok := ParseForwardLine("FORWARD:89147873:svc-a:127.0.0.1:18080\n")
	if !ok {
		t.Fatal("ok=false, want true")
	}
	if proxyID != "89147873" || name != "svc-a" || backend != "127.0.0.1:18080" {
		t.Errorf("got (%q, %q, %q), want (%q, %q, %q)",
			proxyID, name, backend, "89147873", "svc-a", "127.0.0.1:18080")
	}
}

func TestParseForwardLineRejectsIncomplete(t *testing.T) {
	// A FORWARD line missing any of the 4 fields must not be accepted.
	for _, line := range []string{
		"FORWARD:1:2\n",
		"FORWARD:1:2:\n",
		"FORWARD::2:3\n",
		"FORWARD:1::3\n",
		"FORWARD:\n",
		"DATA:1\n",
	} {
		if _, _, _, ok := ParseForwardLine(line); ok {
			t.Errorf("ParseForwardLine(%q) ok=true, want false", line)
		}
	}
}

func TestParseDataLine(t *testing.T) {
	cases := []struct {
		line string
		want string
		ok   bool
	}{
		{"DATA:89147873\n", "89147873", true},
		{"DATA:89147873", "89147873", true},
		{"  DATA:89147873  \n", "89147873", true},
		{"DATA:89147873 trailing junk\n", "89147873", true},
		{"DATA:\n", "", false},
		{"DATA:\n   \n", "", false},
		{"FORWARD:1:2:3\n", "", false},
		{"", "", false},
	}

	for _, tc := range cases {
		got, ok := ParseDataLine(tc.line)
		if ok != tc.ok || (ok && got != tc.want) {
			t.Errorf("ParseDataLine(%q) = (%q, %v), want (%q, %v)", tc.line, got, ok, tc.want, tc.ok)
		}
	}
}

func TestFormatForwardMatchesParser(t *testing.T) {
	line := FormatForward("pid123", "svc", "backend.local:9000")
	if line != "FORWARD:pid123:svc:backend.local:9000\n" {
		t.Fatalf("unexpected format: %q", line)
	}
	proxyID, name, backend, ok := ParseForwardLine(line)
	if !ok || proxyID != "pid123" || name != "svc" || backend != "backend.local:9000" {
		t.Errorf("parser disagrees with formatter: (%q,%q,%q,%v)", proxyID, name, backend, ok)
	}
}

func TestFormatRegisterSkipsIncompleteEntries(t *testing.T) {
	// Entries missing name or backend must be dropped rather than emitting ":".
	line := FormatRegisterWithPeerID("p", "1.2.3.4:6443", []Registration{
		reg("good", "h:1"),
		reg("", "h:2"),
		reg("bad", ""),
		reg("  ", "h:3"),
	})
	got, ok := ParseRegisterLine(line)
	if !ok {
		t.Fatal("ok=false, want true")
	}
	want := []Registration{{Name: "good", Backend: "h:1", PeerID: "p", PeerAddr: "1.2.3.4:6443"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %#v, want %#v", got, want)
	}
}

func TestFormatRegisterWithPeerIDFallsBackWhenPeerInfoMissing(t *testing.T) {
	// Without peer_id the old format must be used so legacy peers can parse it.
	line := FormatRegisterWithPeerID("", "1.2.3.4:6443", []Registration{reg("a", "h:1")})
	if line != "REGISTER:a:h:1\n" {
		t.Errorf("got %q, want %q", line, "REGISTER:a:h:1\n")
	}
}
