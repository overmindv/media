package httpapi

import (
	"fmt"
	"math"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

func BenchmarkUploadLimiter(b *testing.B) {
	for _, count := range []int{1, 1000, 10000, 100000} {
		b.Run(fmt.Sprintf("keys_%d", count), func(b *testing.B) {
			limiter := newUploadLimiter(math.MaxInt, time.Hour)
			keys := make([]string, count)
			for i := range keys {
				keys[i] = "user-" + strconv.Itoa(i)
				limiter.Allow(keys[i])
			}
			index, accepted := 0, 0
			b.ReportAllocs()
			for b.Loop() {
				if limiter.Allow(keys[index]) {
					accepted++
				}
				index++
				if index == len(keys) {
					index = 0
				}
			}
			b.ReportMetric(float64(len(limiter.items)), "retained_keys")
			b.ReportMetric(float64(accepted)/float64(b.N), "accepted/op")
		})
	}
}

func BenchmarkUploadLimiterParallel(b *testing.B) {
	limiter := newUploadLimiter(math.MaxInt, time.Hour)
	keys := make([]string, 1000)
	for i := range keys {
		keys[i] = "user-" + strconv.Itoa(i)
		limiter.Allow(keys[i])
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(iterations *testing.PB) {
		index := 0
		for iterations.Next() {
			limiter.Allow(keys[index])
			index++
			if index == len(keys) {
				index = 0
			}
		}
	})
}

func BenchmarkUploadLimiterRetained(b *testing.B) {
	for _, fixture := range []struct {
		name   string
		count  int
		padded bool
		width  int
	}{
		{
			name:  "unique_keys",
			count: 100000,
		},
		{
			name:  "max_length_keys",
			count: 100000,
			width: 128,
		},
		{
			name:   "header_slices",
			count:  128,
			padded: true,
		},
	} {
		b.Run(fixture.name, func(b *testing.B) {
			var retained uint64
			var keys int
			b.ReportAllocs()
			for b.Loop() {
				runtime.GC()
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				limiter := populateLimiter(fixture.count, fixture.padded, fixture.width)
				runtime.GC()
				runtime.ReadMemStats(&after)
				if after.HeapAlloc > before.HeapAlloc {
					retained += after.HeapAlloc - before.HeapAlloc
				}
				keys = len(limiter.items)
				runtime.KeepAlive(limiter)
			}
			b.ReportMetric(float64(retained)/float64(b.N), "retained_bytes")
			b.ReportMetric(float64(keys), "retained_keys")
		})
	}
}

func populateLimiter(count int, padded bool, width int) *uploadLimiter {
	limiter := newUploadLimiter(math.MaxInt, time.Hour)
	for i := range count {
		key := "user-" + strconv.Itoa(i)
		if width > len(key) {
			key = strings.Repeat("0", width-len(key)) + key
		}
		if padded {
			key = strings.Repeat(" ", 64<<10) + key
		}
		limiter.Allow(strings.TrimSpace(key))
	}

	return limiter
}
