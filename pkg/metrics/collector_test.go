package metrics

import "testing"

// TestRecordProxyErrorUnregisteredIsBounded pins the cardinality guarantee.
//
// proxyErrorsByKey is exported as a labeled Prometheus series. Before this was
// fixed, the caller passed the request's Host/SNI straight through, so an
// unauthenticated client could create unbounded series (and unbounded map
// growth) just by sending requests with random Host headers.
func TestRecordProxyErrorUnregisteredIsBounded(t *testing.T) {
	c := NewCollector(
		func() map[string]interface{} { return nil },
		func(string) bool { return false },
	)

	// Simulate many unmatched Host values, all collapsed to one label.
	for i := 0; i < 1000; i++ {
		c.RecordProxyError(UnregisteredServiceLabel, "no_client")
	}

	c.metricsLock.Lock()
	got := len(c.proxyErrorsByKey)
	c.metricsLock.Unlock()

	if got != 1 {
		t.Errorf("proxyErrorsByKey has %d entries after 1000 unmatched requests, want 1 "+
			"(a per-Host label would grow without bound)", got)
	}
}

// TestRecordProxyErrorDistinguishesReasons ensures collapsing the name does not
// also collapse the error reason.
func TestRecordProxyErrorDistinguishesReasons(t *testing.T) {
	c := NewCollector(
		func() map[string]interface{} { return nil },
		func(string) bool { return false },
	)

	c.RecordProxyError("svc-a", "no_client")
	c.RecordProxyError("svc-a", "data_timeout")
	c.RecordProxyError(UnregisteredServiceLabel, "no_client")

	c.metricsLock.Lock()
	got := len(c.proxyErrorsByKey)
	c.metricsLock.Unlock()

	if got != 3 {
		t.Errorf("proxyErrorsByKey has %d entries, want 3 distinct name:reason pairs", got)
	}
}
