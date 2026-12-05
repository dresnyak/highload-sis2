package metrics

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

type poolCollector struct {
	name string
	pool *pgxpool.Pool

	acquired, idle, total, max *prometheus.Desc
	acquires, emptyAcquires    *prometheus.Desc
	waitSeconds                *prometheus.Desc
}

func RegisterPool(name string, pool *pgxpool.Pool) {
	labels := prometheus.Labels{"pool": name}
	d := func(n, help string) *prometheus.Desc { return prometheus.NewDesc(n, help, nil, labels) }
	prometheus.MustRegister(&poolCollector{
		name:          name,
		pool:          pool,
		acquired:      d("pgxpool_acquired_conns", "Connections in use."),
		idle:          d("pgxpool_idle_conns", "Idle connections."),
		total:         d("pgxpool_total_conns", "Open connections."),
		max:           d("pgxpool_max_conns", "Pool size limit."),
		acquires:      d("pgxpool_acquire_total", "Successful acquires."),
		emptyAcquires: d("pgxpool_empty_acquire_total", "Acquires that had to wait for a free connection."),
		waitSeconds:   d("pgxpool_acquire_wait_seconds_total", "Total time spent acquiring connections, waiting included."),
	})
}

func (c *poolCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.acquired, c.idle, c.total, c.max, c.acquires, c.emptyAcquires, c.waitSeconds} {
		ch <- d
	}
}

func (c *poolCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.pool.Stat()
	ch <- prometheus.MustNewConstMetric(c.acquired, prometheus.GaugeValue, float64(s.AcquiredConns()))
	ch <- prometheus.MustNewConstMetric(c.idle, prometheus.GaugeValue, float64(s.IdleConns()))
	ch <- prometheus.MustNewConstMetric(c.total, prometheus.GaugeValue, float64(s.TotalConns()))
	ch <- prometheus.MustNewConstMetric(c.max, prometheus.GaugeValue, float64(s.MaxConns()))
	ch <- prometheus.MustNewConstMetric(c.acquires, prometheus.CounterValue, float64(s.AcquireCount()))
	ch <- prometheus.MustNewConstMetric(c.emptyAcquires, prometheus.CounterValue, float64(s.EmptyAcquireCount()))
	ch <- prometheus.MustNewConstMetric(c.waitSeconds, prometheus.CounterValue, s.AcquireDuration().Seconds())
}
