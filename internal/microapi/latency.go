package microapi

import (
	"sort"
	"sync/atomic"
	"time"
)

// LatencyBoundsMs are the upper bounds of LatencyHistogram buckets; one more bucket counts slower calls.
var LatencyBoundsMs = [...]float64{1, 5, 10, 25, 50, 100, 250, 500, 1000}

// LatencyBuckets is the number of LatencyHistogram buckets.
const LatencyBuckets = len(LatencyBoundsMs) + 1

// LatencyHistogram counts call durations into LatencyBoundsMs buckets. Safe for concurrent use.
type LatencyHistogram struct {
	counts [LatencyBuckets]atomic.Int64
}

func (h *LatencyHistogram) Observe(d time.Duration) {
	ms := float64(d.Microseconds()) / 1000
	h.counts[sort.SearchFloat64s(LatencyBoundsMs[:], ms)].Add(1)
}

// Snapshot returns the cumulative count per bucket.
func (h *LatencyHistogram) Snapshot() []int64 {
	out := make([]int64, LatencyBuckets)
	for i := range h.counts {
		out[i] = h.counts[i].Load()
	}
	return out
}

// LatencyPercentile estimates the q-quantile (0..1) in ms from bucket counts, interpolating
// linearly within a bucket. Calls slower than the last bound report that bound.
func LatencyPercentile(counts []int64, q float64) float64 {
	var total int64
	for _, c := range counts {
		total += c
	}
	if total == 0 {
		return 0
	}
	rank := q * float64(total)
	var cum, lower float64
	for i, c := range counts {
		if i >= len(LatencyBoundsMs) {
			return lower
		}
		upper := LatencyBoundsMs[i]
		if c > 0 && cum+float64(c) >= rank {
			return lower + (upper-lower)*(rank-cum)/float64(c)
		}
		cum += float64(c)
		lower = upper
	}
	return lower
}

// EndpointStatsData is the custom `data` each endpoint reports in $SRV.STATS.
type EndpointStatsData struct {
	LatencyBuckets []int64 `json:"latency_buckets"`
}
