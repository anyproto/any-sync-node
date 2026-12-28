package peermanager

import (
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
)

type reconcilerStat struct {
	// equal and different are the results of comparisons.
	// A closed space that differs is compared twice before its sync.
	equal, different atomic.Uint64
	syncs            atomic.Uint64
	// errors are failed comparisons and loads. A failed sync returns no error, the next comparison finds a difference.
	errors     atomic.Uint64
	dialErrors atomic.Uint64
}

func registerMetric(r *reconciler, registry *prometheus.Registry) {
	gauge := func(name, help string, value func() float64) {
		registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: "node",
			Subsystem: "reconciler",
			Name:      name,
			Help:      help,
		}, value))
	}
	gauge("waiting", "comparisons of a space with one owner that are still to be made", func() float64 {
		return float64(r.waiting())
	})
	gauge("equal", "comparisons that found equal copies, since start", func() float64 {
		return float64(r.stat.equal.Load())
	})
	gauge("different", "comparisons that found different copies, since start", func() float64 {
		return float64(r.stat.different.Load())
	})
	gauge("syncs", "head syncs started because copies were different, since start", func() float64 {
		return float64(r.stat.syncs.Load())
	})
	gauge("errors", "failed comparisons and loads, since start", func() float64 {
		return float64(r.stat.errors.Load())
	})
	gauge("dial_errors", "failed lookups of owners, since start", func() float64 {
		return float64(r.stat.dialErrors.Load())
	})
}
