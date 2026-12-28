// Package metrics exposes the ingester's Prometheus metrics.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/tazzledazzle/click-haus-prof/telemetry-ingestion-pipeline/internal/flush"
)

type Ingester struct {
	registry *prometheus.Registry

	events          *prometheus.CounterVec
	dlqRecords      *prometheus.CounterVec
	rejectedBatches prometheus.Counter
	flushErrors     prometheus.Counter
	batchEvents     prometheus.Histogram
	flushSeconds    prometheus.Histogram
}

func New() *Ingester {
	m := &Ingester{
		registry: prometheus.NewRegistry(),
		events: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gbj_events_total", Help: "Events in committed batches.",
		}, []string{"result", "reason"}),
		dlqRecords: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gbj_dlq_records_total", Help: "Kafka records sent to the dead-letter topic.",
		}, []string{"kind"}),
		rejectedBatches: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gbj_rejected_batches_total", Help: "Batches the database refused.",
		}),
		flushErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gbj_flush_errors_total", Help: "Failed flush attempts, each of which is retried.",
		}),
		batchEvents: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "gbj_flush_batch_events", Help: "Events per committed batch.",
			Buckets: prometheus.ExponentialBuckets(10, 4, 7),
		}),
		flushSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "gbj_flush_duration_seconds", Help: "Time to insert and commit one batch.",
		}),
	}
	m.registry.MustRegister(m.events, m.dlqRecords, m.rejectedBatches, m.flushErrors,
		m.batchEvents, m.flushSeconds,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	for _, kind := range []string{"rejected", "undecodable"} {
		m.dlqRecords.WithLabelValues(kind)
	}
	m.events.WithLabelValues("written", "")
	return m
}

func (m *Ingester) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// Flushed records one committed batch.
func (m *Ingester) Flushed(s flush.Stats) {
	m.events.WithLabelValues("written", "").Add(float64(s.Written))
	total := s.Written + s.Rejected
	for reason, n := range s.Invalid {
		m.events.WithLabelValues("invalid", reason).Add(float64(n))
		total += n
	}
	m.dlqRecords.WithLabelValues("undecodable").Add(float64(s.Undecodable))
	if s.RejectedRecords > 0 {
		m.rejectedBatches.Inc()
		m.events.WithLabelValues("rejected", "").Add(float64(s.Rejected))
		m.dlqRecords.WithLabelValues("rejected").Add(float64(s.RejectedRecords))
	}
	m.batchEvents.Observe(float64(total))
	m.flushSeconds.Observe(s.Duration.Seconds())
}

// Failed records an attempt that will be retried.
func (m *Ingester) Failed(error) { m.flushErrors.Inc() }
