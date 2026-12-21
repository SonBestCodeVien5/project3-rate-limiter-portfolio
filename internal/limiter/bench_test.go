package limiter

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Microbenchmarks for the cost of a single quota decision, isolated from HTTP,
// Nginx and the simulated backend. Redis cases need REDIS_TEST_ADDR.
//
//	go test -run '^$' -bench . -benchmem ./internal/limiter
//	REDIS_TEST_ADDR=127.0.0.1:6379 go test -run '^$' -bench . -benchmem ./internal/limiter

func benchPolicies() []Policy {
	return []Policy{
		{Algorithm: FixedWindow, Limit: 1_000_000, Window: time.Second, Capacity: 1_000_000, Rate: 1_000_000},
		{Algorithm: TokenBucket, Limit: 1_000_000, Window: time.Second, Capacity: 1_000_000, Rate: 1_000_000},
	}
}

func runAllow(b *testing.B, l Limiter, keyCount int) {
	ctx := context.Background()
	keys := make([]string, keyCount)
	for i := range keys {
		keys[i] = fmt.Sprintf("client-%d", i)
	}
	var rejects atomic.Uint64
	var workerIndex atomic.Uint64
	var errOnce sync.Once
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		worker := int(workerIndex.Add(1)-1) % runtime.GOMAXPROCS(0)
		keyIndex := worker * len(keys) / runtime.GOMAXPROCS(0)
		localRejects := uint64(0)
		for pb.Next() {
			d, err := l.Allow(ctx, keys[keyIndex])
			keyIndex++
			if keyIndex == len(keys) {
				keyIndex = 0
			}
			if err != nil {
				errOnce.Do(func() { b.Error(err) })
				return
			}
			if !d.Allowed {
				localRejects++
			}
		}
		rejects.Add(localRejects)
	})
	b.StopTimer()
	if b.Failed() {
		return
	}
	b.ReportMetric((float64(b.N)-float64(rejects.Load()))/float64(b.N), "allows/op")
	b.ReportMetric(float64(rejects.Load())/float64(b.N), "rejects/op")
}

func BenchmarkLocalAllow(b *testing.B) {
	for _, p := range benchPolicies() {
		for _, keys := range []int{1, 1000} {
			b.Run(fmt.Sprintf("%s/keys=%d", p.Algorithm, keys), func(b *testing.B) {
				l, err := NewLocal(p)
				if err != nil {
					b.Fatal(err)
				}
				runAllow(b, l, keys)
			})
		}
	}
}

func BenchmarkRedisAllow(b *testing.B) {
	addr := os.Getenv("REDIS_TEST_ADDR")
	if addr == "" {
		b.Skip("set REDIS_TEST_ADDR to benchmark the Redis limiter")
	}
	c := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1, ContextTimeoutEnabled: true})
	defer c.Close()
	if err := c.Ping(context.Background()).Err(); err != nil {
		b.Fatalf("Redis unavailable: %v", err)
	}
	for _, p := range benchPolicies() {
		for _, keys := range []int{1, 1000} {
			b.Run(fmt.Sprintf("%s/keys=%d", p.Algorithm, keys), func(b *testing.B) {
				l, err := NewRedis(c, p, fmt.Sprintf("bench-%d", time.Now().UnixNano()))
				if err != nil {
					b.Fatal(err)
				}
				runAllow(b, l, keys)
			})
		}
	}
}
