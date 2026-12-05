package resilience

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	metricBulkheadRejected = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "bulkhead_rejected_total", Help: "Requests rejected because the in-flight limit was reached.",
	}, []string{"kind"})
	metricInFlight = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bulkhead_in_flight", Help: "Requests in flight per compartment.",
	}, []string{"kind"})
)

type Bulkhead struct {
	reads, writes chan struct{}
}

func NewBulkhead(maxReads, maxWrites int) *Bulkhead {
	b := &Bulkhead{}
	if maxReads > 0 {
		b.reads = make(chan struct{}, maxReads)
	}
	if maxWrites > 0 {
		b.writes = make(chan struct{}, maxWrites)
	}
	return b
}

func (b *Bulkhead) Acquire(write bool) (release func(), ok bool) {
	sem, kind := b.reads, "read"
	if write {
		sem, kind = b.writes, "write"
	}
	if sem == nil {
		return func() {}, true
	}
	select {
	case sem <- struct{}{}:
		metricInFlight.WithLabelValues(kind).Inc()
		return func() {
			<-sem
			metricInFlight.WithLabelValues(kind).Dec()
		}, true
	default:
		metricBulkheadRejected.WithLabelValues(kind).Inc()
		return nil, false
	}
}
