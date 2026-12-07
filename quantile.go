package main

import (
	"math"
	"sort"
	"strconv"
)

// histogramQuantile reads a Prometheus histogram and returns the value at
// quantile q (0..1), linearly interpolated inside the bucket that contains it.
//
// Why this exists: the mean UNDERSTATES how long a slot is held, and that
// understatement is not harmless — a caller waiting for a slot gives up when its
// budget expires, and giving up means failing over. Measured on the Spark
// 2026-12-07: mean request latency 2.3 s while 25 of 26 finished requests took
// up to 5 s, so six concurrent streams at a 4-stream cap produced five failovers
// to a paid provider for want of one second of patience.
//
// The engine publishes a real histogram (tensorfold:request_latency_seconds_*),
// so the honest instrument is a high quantile rather than the mean. q<=0.5 is
// still allowed (tests and small samples use it), but the capacity estimate asks
// for the tail.
//
// Returns (value, true) only when the histogram is complete and non-empty:
// a missing bucket, a non-monotonic count, or a zero total is "unknown", never
// a fabricated number.
func histogramQuantile(samples []Sample, names []string, q float64) (float64, bool) {
	if len(names) == 0 || q < 0 || q > 1 {
		return 0, false
	}
	wanted := make(map[string]bool, len(names)*3)
	for _, n := range names {
		wanted[n] = true
		wanted[n+"_bucket"] = true
		wanted[n+"_count"] = true
	}

	type bucket struct {
		le    float64
		count float64
	}
	var buckets []bucket
	total := -1.0
	haveInf := false

	for _, s := range samples {
		if !wanted[s.Name] {
			continue
		}
		switch {
		case s.Name == names[0]+"_count" && len(names) == 1:
			total = s.Value
		case len(s.Name) > 6 && s.Name[len(s.Name)-6:] == "_count":
			total = s.Value
		case len(s.Name) > 7 && s.Name[len(s.Name)-7:] == "_bucket":
			le := s.Label("le")
			if le == "" {
				continue
			}
			var bound float64
			if le == "+Inf" {
				bound = math.Inf(1)
				haveInf = true
			} else {
				v, err := strconv.ParseFloat(le, 64)
				if err != nil {
					continue
				}
				bound = v
			}
			buckets = append(buckets, bucket{le: bound, count: s.Value})
		}
	}
	if total <= 0 || len(buckets) == 0 || !haveInf {
		return 0, false
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i].le < buckets[j].le })

	// Validate the whole histogram before reading any quantile out of it. A
	// cumulative histogram that ever decreases, or whose +Inf count disagrees
	// with _count, is not a distribution this code may draw conclusions from.
	for i := 1; i < len(buckets); i++ {
		if buckets[i].count < buckets[i-1].count {
			return 0, false
		}
	}
	if last := buckets[len(buckets)-1]; math.Abs(last.count-total) > 0.5 {
		return 0, false
	}

	rank := q * total
	prevBound, prevCount := 0.0, 0.0
	for _, b := range buckets {
		if b.count >= rank {
			if math.IsInf(b.le, 1) {
				// Everything up to +Inf: the top finite bound is the honest floor.
				for i := len(buckets) - 1; i >= 0; i-- {
					if !math.IsInf(buckets[i].le, 1) {
						return buckets[i].le, true
					}
				}
				return 0, false
			}
			inBucket := b.count - prevCount
			if inBucket <= 0 {
				return b.le, true
			}
			frac := (rank - prevCount) / inBucket
			if frac < 0 {
				frac = 0
			}
			if frac > 1 {
				frac = 1
			}
			return prevBound + frac*(b.le-prevBound), true
		}
		prevBound, prevCount = b.le, b.count
	}
	return 0, false
}

// serviceQuantile is the quantile of request service time the capacity estimate
// waits on. 0.9 because a caller that waits for the median slot gets a failover
// half the time: the cost of waiting slightly too long is a few hundred
// milliseconds, the cost of giving up is a cold prefill on a paid provider.
const serviceQuantile = 0.9
