//go:build integration

package dynamodb

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"relay/internal/resilience"
)

func TestRateLimiterBurstRefillAndTTL(t *testing.T) {
	_, client, table := newTestStore(t)
	now := time.Now().UTC()
	l := NewRateLimiter(client, table, func() time.Time { return now })
	rate := resilience.Rate{Burst: 3, PerSecond: 2}
	ctx := context.Background()

	for i := range 3 {
		ok, _, err := l.Allow(ctx, "phone#+33612345678", rate)
		if err != nil || !ok {
			t.Fatalf("call %d of the burst: ok=%v err=%v", i+1, ok, err)
		}
	}
	ok, retryAfter, err := l.Allow(ctx, "phone#+33612345678", rate)
	if err != nil || ok || retryAfter != 500*time.Millisecond {
		t.Fatalf("ok=%v retryAfter=%v err=%v, want refused for 500ms", ok, retryAfter, err)
	}
	if ok, _, _ := l.Allow(ctx, "phone#+33600000000", rate); !ok {
		t.Error("keys must be independent")
	}

	now = now.Add(500 * time.Millisecond)
	if ok, _, _ := l.Allow(ctx, "phone#+33612345678", rate); !ok {
		t.Error("a token must be back after 500ms")
	}

	// The bucket expires once it would be full again (1.5s) plus a margin.
	raw, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: map[string]types.AttributeValue{
		"pk": str("RL#phone#+33612345678"), "sk": str("BUCKET"),
	}})
	if err != nil || raw.Item == nil {
		t.Fatalf("bucket item missing: %v", err)
	}
	ttl, _ := getN(raw.Item, "ttl")
	if want := now.Add(1500*time.Millisecond + time.Minute).Unix(); ttl != want {
		t.Errorf("ttl = %d, want %d", ttl, want)
	}
}

// Several API instances hitting the same bucket: the conditional write must
// let exactly Burst calls through.
func TestRateLimiterIsExactAcrossConcurrentInstances(t *testing.T) {
	_, client, table := newTestStore(t)
	now := time.Now().UTC()
	rate := resilience.Rate{Burst: 5, PerSecond: 0.0001}

	var allowed, failed atomic.Int32
	var wg sync.WaitGroup
	for range 4 { // four "instances"
		l := NewRateLimiter(client, table, func() time.Time { return now })
		for range 10 {
			wg.Go(func() {
				ok, _, err := l.Allow(context.Background(), "client#shared", rate)
				if err != nil {
					failed.Add(1)
				} else if ok {
					allowed.Add(1)
				}
			})
		}
	}
	wg.Wait()
	if failed.Load() != 0 || allowed.Load() != 5 {
		t.Fatalf("allowed = %d, errors = %d; want exactly 5 and 0", allowed.Load(), failed.Load())
	}
}
