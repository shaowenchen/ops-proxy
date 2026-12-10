package client

import (
	"fmt"
	"sync"
	"time"

	"github.com/ops-proxy/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// metricsCollector exports client-side forwarding and control-link metrics.
// This is separate from server-side ops_proxy_* metrics.
type metricsCollector struct {
	info                    *prometheus.Desc
	peerConnected           *prometheus.Desc
	peerReconnectsTotal     *prometheus.Desc
	peerHeartbeatsTotal     *prometheus.Desc
	forwardsTotal           *prometheus.Desc
	forwardsFailedTotal     *prometheus.Desc
	activeForwards          *prometheus.Desc
	forwardBytesTxTotal     *prometheus.Desc
	forwardBytesRxTotal     *prometheus.Desc
	forwardDurationSeconds  *prometheus.Desc
	backendDialSeconds      *prometheus.Desc
	dataDialSeconds         *prometheus.Desc

	// state
	mu                      sync.RWMutex
	peerUp                  map[string]float64            // peer_addr -> 1/0
	peerReconnects          map[string]float64            // peer_addr -> count
	peerHeartbeats          map[string]float64            // peer_addr -> count
	forwards                map[string]float64            // client_name -> count
	forwardsFail            map[string]map[string]float64 // client_name -> reason -> count
	active                  map[string]float64            // client_name -> gauge
	bytesTx                 map[string]float64            // client_name -> bytes (backend -> server)
	bytesRx                 map[string]float64            // client_name -> bytes (server -> backend)
	forwardDurationSum      map[string]float64            // client_name -> sum seconds
	forwardDurationCount    map[string]float64            // client_name -> count
	backendDialDurationSum  map[string]float64            // client_name -> sum seconds
	backendDialDurationCnt  map[string]float64            // client_name -> count
	dataDialDurationSum     map[string]float64            // client_name -> sum seconds
	dataDialDurationCnt     map[string]float64            // client_name -> count
}

var (
	clientMetricsOnce sync.Once
	clientMetrics     *metricsCollector
)

// NewMetricsCollector returns a singleton prometheus.Collector for client-side metrics.
func NewMetricsCollector() prometheus.Collector {
	clientMetricsOnce.Do(func() {
		clientMetrics = &metricsCollector{
			info: prometheus.NewDesc(
				"ops_proxy_client_info",
				"Client process info metric (always 1)",
				[]string{"namespace", "node", "pod"},
				nil,
			),
			peerConnected: prometheus.NewDesc(
				"ops_proxy_client_peer_connected",
				"Control link connection status to remote peer (1=connected, 0=disconnected)",
				[]string{"remote_peer", "namespace", "node", "pod"},
				nil,
			),
			peerReconnectsTotal: prometheus.NewDesc(
				"ops_proxy_client_peer_reconnects_total",
				"Total reconnect/disconnect transitions on outbound peer link",
				[]string{"remote_peer", "reason", "namespace", "node", "pod"},
				nil,
			),
			peerHeartbeatsTotal: prometheus.NewDesc(
				"ops_proxy_client_peer_heartbeats_total",
				"Total periodic REGISTER heartbeats sent to remote peer",
				[]string{"remote_peer", "namespace", "node", "pod"},
				nil,
			),
			forwardsTotal: prometheus.NewDesc(
				"ops_proxy_client_forwards_total",
				"Total number of forward requests handled by client (by routing name)",
				[]string{"client_name", "namespace", "node", "pod"},
				nil,
			),
			forwardsFailedTotal: prometheus.NewDesc(
				"ops_proxy_client_forwards_failed_total",
				"Total number of failed forward requests handled by client (by routing name and reason)",
				[]string{"client_name", "reason", "namespace", "node", "pod"},
				nil,
			),
			activeForwards: prometheus.NewDesc(
				"ops_proxy_client_active_forwards",
				"Current number of in-flight forward requests on client (by routing name)",
				[]string{"client_name", "namespace", "node", "pod"},
				nil,
			),
			forwardBytesTxTotal: prometheus.NewDesc(
				"ops_proxy_client_forward_bytes_tx_total",
				"Total bytes sent from local backend to remote peer via DATA channel",
				[]string{"client_name", "namespace", "node", "pod"},
				nil,
			),
			forwardBytesRxTotal: prometheus.NewDesc(
				"ops_proxy_client_forward_bytes_rx_total",
				"Total bytes received from remote peer and sent to local backend via DATA channel",
				[]string{"client_name", "namespace", "node", "pod"},
				nil,
			),
			forwardDurationSeconds: prometheus.NewDesc(
				"ops_proxy_client_forward_duration_seconds",
				"Average client forward duration in seconds",
				[]string{"client_name", "namespace", "node", "pod"},
				nil,
			),
			backendDialSeconds: prometheus.NewDesc(
				"ops_proxy_client_backend_dial_seconds",
				"Average local backend TCP dial duration in seconds",
				[]string{"client_name", "namespace", "node", "pod"},
				nil,
			),
			dataDialSeconds: prometheus.NewDesc(
				"ops_proxy_client_data_dial_seconds",
				"Average DATA channel dial-back duration to remote peer in seconds",
				[]string{"client_name", "namespace", "node", "pod"},
				nil,
			),
			peerUp:                 make(map[string]float64),
			peerReconnects:         make(map[string]float64),
			peerHeartbeats:         make(map[string]float64),
			forwards:               make(map[string]float64),
			forwardsFail:           make(map[string]map[string]float64),
			active:                 make(map[string]float64),
			bytesTx:                make(map[string]float64),
			bytesRx:                make(map[string]float64),
			forwardDurationSum:     make(map[string]float64),
			forwardDurationCount:   make(map[string]float64),
			backendDialDurationSum: make(map[string]float64),
			backendDialDurationCnt: make(map[string]float64),
			dataDialDurationSum:    make(map[string]float64),
			dataDialDurationCnt:    make(map[string]float64),
		}
	})
	return clientMetrics
}

func (m *metricsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- m.info
	ch <- m.peerConnected
	ch <- m.peerReconnectsTotal
	ch <- m.peerHeartbeatsTotal
	ch <- m.forwardsTotal
	ch <- m.forwardsFailedTotal
	ch <- m.activeForwards
	ch <- m.forwardBytesTxTotal
	ch <- m.forwardBytesRxTotal
	ch <- m.forwardDurationSeconds
	ch <- m.backendDialSeconds
	ch <- m.dataDialSeconds
}

func (m *metricsCollector) Collect(ch chan<- prometheus.Metric) {
	namespace, node, pod := metrics.ScrapingMeta()

	ch <- prometheus.MustNewConstMetric(m.info, prometheus.GaugeValue, 1, namespace, node, pod)

	m.mu.RLock()
	defer m.mu.RUnlock()

	for peer, up := range m.peerUp {
		ch <- prometheus.MustNewConstMetric(m.peerConnected, prometheus.GaugeValue, up, peer, namespace, node, pod)
	}
	for key, v := range m.peerReconnects {
		idx := len(key)
		for i := len(key) - 1; i >= 0; i-- {
			if key[i] == '|' {
				idx = i
				break
			}
		}
		if idx < len(key) {
			peer, reason := key[:idx], key[idx+1:]
			ch <- prometheus.MustNewConstMetric(m.peerReconnectsTotal, prometheus.CounterValue, v, peer, reason, namespace, node, pod)
		}
	}
	for peer, v := range m.peerHeartbeats {
		ch <- prometheus.MustNewConstMetric(m.peerHeartbeatsTotal, prometheus.CounterValue, v, peer, namespace, node, pod)
	}
	for name, v := range m.forwards {
		ch <- prometheus.MustNewConstMetric(m.forwardsTotal, prometheus.CounterValue, v, name, namespace, node, pod)
	}
	for name, byReason := range m.forwardsFail {
		for reason, v := range byReason {
			ch <- prometheus.MustNewConstMetric(m.forwardsFailedTotal, prometheus.CounterValue, v, name, reason, namespace, node, pod)
		}
	}
	for name, v := range m.active {
		ch <- prometheus.MustNewConstMetric(m.activeForwards, prometheus.GaugeValue, v, name, namespace, node, pod)
	}
	for name, v := range m.bytesTx {
		ch <- prometheus.MustNewConstMetric(m.forwardBytesTxTotal, prometheus.CounterValue, v, name, namespace, node, pod)
	}
	for name, v := range m.bytesRx {
		ch <- prometheus.MustNewConstMetric(m.forwardBytesRxTotal, prometheus.CounterValue, v, name, namespace, node, pod)
	}
	for name, sum := range m.forwardDurationSum {
		if cnt := m.forwardDurationCount[name]; cnt > 0 {
			ch <- prometheus.MustNewConstMetric(m.forwardDurationSeconds, prometheus.GaugeValue, sum/cnt, name, namespace, node, pod)
		}
	}
	for name, sum := range m.backendDialDurationSum {
		if cnt := m.backendDialDurationCnt[name]; cnt > 0 {
			ch <- prometheus.MustNewConstMetric(m.backendDialSeconds, prometheus.GaugeValue, sum/cnt, name, namespace, node, pod)
		}
	}
	for name, sum := range m.dataDialDurationSum {
		if cnt := m.dataDialDurationCnt[name]; cnt > 0 {
			ch <- prometheus.MustNewConstMetric(m.dataDialSeconds, prometheus.GaugeValue, sum/cnt, name, namespace, node, pod)
		}
	}
}

func recordClientPeerStatus(peerAddr string, up bool) {
	if clientMetrics == nil || peerAddr == "" {
		return
	}
	clientMetrics.mu.Lock()
	defer clientMetrics.mu.Unlock()
	if up {
		clientMetrics.peerUp[peerAddr] = 1
	} else {
		clientMetrics.peerUp[peerAddr] = 0
	}
}

func recordClientPeerReconnect(peerAddr, reason string) {
	if clientMetrics == nil || peerAddr == "" {
		return
	}
	clientMetrics.mu.Lock()
	defer clientMetrics.mu.Unlock()
	clientMetrics.peerReconnects[fmt.Sprintf("%s|%s", peerAddr, reason)]++
}

func recordClientPeerHeartbeat(peerAddr string) {
	if clientMetrics == nil || peerAddr == "" {
		return
	}
	clientMetrics.mu.Lock()
	defer clientMetrics.mu.Unlock()
	clientMetrics.peerHeartbeats[peerAddr]++
}

func recordClientForwardStart(name string) {
	if clientMetrics == nil {
		return
	}
	clientMetrics.mu.Lock()
	defer clientMetrics.mu.Unlock()
	clientMetrics.active[name]++
}

func recordClientForwardSuccess(name string) {
	if clientMetrics == nil {
		return
	}
	clientMetrics.mu.Lock()
	defer clientMetrics.mu.Unlock()
	clientMetrics.forwards[name]++
	if clientMetrics.active[name] > 0 {
		clientMetrics.active[name]--
	}
}

func recordClientForwardFail(name, reason string) {
	if clientMetrics == nil {
		return
	}
	clientMetrics.mu.Lock()
	defer clientMetrics.mu.Unlock()
	clientMetrics.forwards[name]++
	if _, ok := clientMetrics.forwardsFail[name]; !ok {
		clientMetrics.forwardsFail[name] = make(map[string]float64)
	}
	clientMetrics.forwardsFail[name][reason]++
	if clientMetrics.active[name] > 0 {
		clientMetrics.active[name]--
	}
}

func recordClientForwardBytes(name string, tx, rx int64, duration time.Duration) {
	if clientMetrics == nil {
		return
	}
	clientMetrics.mu.Lock()
	defer clientMetrics.mu.Unlock()
	clientMetrics.bytesTx[name] += float64(tx)
	clientMetrics.bytesRx[name] += float64(rx)
	clientMetrics.forwardDurationSum[name] += duration.Seconds()
	clientMetrics.forwardDurationCount[name]++
}

func recordClientBackendDialDuration(name string, d time.Duration) {
	if clientMetrics == nil {
		return
	}
	clientMetrics.mu.Lock()
	defer clientMetrics.mu.Unlock()
	clientMetrics.backendDialDurationSum[name] += d.Seconds()
	clientMetrics.backendDialDurationCnt[name]++
}

func recordClientDataDialDuration(name string, d time.Duration) {
	if clientMetrics == nil {
		return
	}
	clientMetrics.mu.Lock()
	defer clientMetrics.mu.Unlock()
	clientMetrics.dataDialDurationSum[name] += d.Seconds()
	clientMetrics.dataDialDurationCnt[name]++
}

