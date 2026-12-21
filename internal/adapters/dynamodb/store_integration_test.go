//go:build integration

package dynamodb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"relay/internal/domain"
)

// newTestStore returns a Store on a fresh table of the local emulator.
func newTestStore(t *testing.T) (*Store, *dynamodb.Client, string) {
	t.Helper()
	if os.Getenv("AWS_ENDPOINT_URL_DYNAMODB") == "" {
		t.Setenv("AWS_ENDPOINT_URL_DYNAMODB", "http://localhost:8700")
	}
	// Dummy credentials: the emulator accepts anything.
	t.Setenv("AWS_ACCESS_KEY_ID", "local")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "local")
	t.Setenv("AWS_REGION", "eu-west-1")

	ctx := context.Background()
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	client := dynamodb.NewFromConfig(cfg)
	table := fmt.Sprintf("relay-test-%d", time.Now().UnixNano())
	if err := EnsureTable(ctx, client, table); err != nil {
		t.Fatalf("emulator not reachable? run `make up` first: %v", err)
	}
	t.Cleanup(func() {
		_, _ = client.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{TableName: &table})
	})
	return NewStore(client, table), client, table
}

// t0 is "now": the emulator enforces TTL, so fixtures must not be created
// already expired.
var t0 = time.Now().UTC().Truncate(time.Second)

func createOTP(t *testing.T, s *Store, id string) *domain.OTP {
	t.Helper()
	otp, err := domain.NewOTP(id, "client-a", "+33612345678", domain.ChannelSMS, []byte{1, 2, 3}, t0)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Create(context.Background(), otp); err != nil {
		t.Fatal(err)
	}
	return otp
}

func TestEnsureTableIsIdempotentAndEnablesTTL(t *testing.T) {
	_, client, table := newTestStore(t)
	ctx := context.Background()
	if err := EnsureTable(ctx, client, table); err != nil {
		t.Fatalf("second EnsureTable: %v", err)
	}
	out, err := client.DescribeTimeToLive(ctx, &dynamodb.DescribeTimeToLiveInput{TableName: &table})
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(out.TimeToLiveDescription.AttributeName) != "ttl" {
		t.Errorf("ttl description = %+v", out.TimeToLiveDescription)
	}
}

func TestCreateAndGetRoundTrip(t *testing.T) {
	s, client, table := newTestStore(t)
	ctx := context.Background()
	want := createOTP(t, s, "req-1")

	got, err := s.Get(ctx, "req-1")
	if err != nil {
		t.Fatal(err)
	}
	if got.ClientID != want.ClientID || got.Phone != want.Phone || got.Channel != want.Channel ||
		string(got.CodeHash) != string(want.CodeHash) || got.Attempts != 0 || got.Used ||
		!got.CreatedAt.Equal(want.CreatedAt) || !got.ExpiresAt.Equal(want.ExpiresAt) ||
		got.DeliveryStatus != domain.DeliveryQueued {
		t.Errorf("got %+v, want %+v", got, want)
	}

	// The TTL attribute is the expiry in epoch seconds.
	raw, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &table, Key: otpKey("req-1")})
	if err != nil {
		t.Fatal(err)
	}
	if ttl, _ := getN(raw.Item, "ttl"); ttl != want.ExpiresAt.Unix() {
		t.Errorf("ttl = %d, want %d", ttl, want.ExpiresAt.Unix())
	}

	if err := s.Create(ctx, want); err == nil {
		t.Error("creating the same request id twice must fail")
	}
	if _, err := s.Get(ctx, "missing"); !errors.Is(err, domain.ErrOTPNotFound) {
		t.Errorf("Get(missing) = %v, want ErrOTPNotFound", err)
	}
}

func TestIncrementAttemptsStopsAtLimitUnderConcurrency(t *testing.T) {
	s, _, _ := newTestStore(t)
	ctx := context.Background()
	createOTP(t, s, "req-1")

	var wg sync.WaitGroup
	var mu sync.Mutex
	okCount, blocked := 0, 0
	for range 20 {
		wg.Go(func() {
			err := s.IncrementAttempts(ctx, "req-1", domain.MaxVerifyAttempts)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				okCount++
			case errors.Is(err, domain.ErrTooManyAttempts):
				blocked++
			default:
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
	wg.Wait()
	got, _ := s.Get(ctx, "req-1")
	if okCount != 5 || blocked != 15 || got.Attempts != 5 {
		t.Fatalf("ok = %d, blocked = %d, stored attempts = %d; want 5, 15 and 5", okCount, blocked, got.Attempts)
	}
	if err := s.IncrementAttempts(ctx, "missing", 5); !errors.Is(err, domain.ErrTooManyAttempts) {
		t.Errorf("missing item = %v", err)
	}
}

func TestMarkUsedOnlyOnce(t *testing.T) {
	s, _, _ := newTestStore(t)
	ctx := context.Background()
	createOTP(t, s, "req-1")
	if err := s.MarkUsed(ctx, "req-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkUsed(ctx, "req-1"); !errors.Is(err, domain.ErrAlreadyUsed) {
		t.Fatalf("second MarkUsed = %v, want ErrAlreadyUsed", err)
	}
	got, _ := s.Get(ctx, "req-1")
	if !got.Used {
		t.Error("otp must be used")
	}
}

func TestDeliveryClaimLifecycle(t *testing.T) {
	s, _, _ := newTestStore(t)
	ctx := context.Background()
	createOTP(t, s, "req-1")
	lease := 30 * time.Second

	if err := s.ClaimDelivery(ctx, "req-1", t0, t0.Add(lease)); err != nil {
		t.Fatal(err)
	}
	// A second worker cannot claim while the lease is valid...
	if err := s.ClaimDelivery(ctx, "req-1", t0.Add(time.Second), t0.Add(lease)); !errors.Is(err, domain.ErrDeliveryNotClaimable) {
		t.Fatalf("claim within lease = %v", err)
	}
	// ...but can take over once it expired.
	later := t0.Add(lease + time.Second)
	if err := s.ClaimDelivery(ctx, "req-1", later, later.Add(lease)); err != nil {
		t.Fatalf("claim after lease: %v", err)
	}
	// Releasing makes it claimable right away.
	if err := s.ReleaseDelivery(ctx, "req-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.ClaimDelivery(ctx, "req-1", later, later.Add(lease)); err != nil {
		t.Fatalf("claim after release: %v", err)
	}

	if err := s.MarkDelivered(ctx, "req-1", domain.ChannelSMS, later); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Get(ctx, "req-1")
	if got.DeliveryStatus != domain.DeliverySent || got.DeliveredVia != domain.ChannelSMS || !got.DeliveredAt.Equal(later) {
		t.Errorf("after delivery: %+v", got)
	}
	// Once sent it can never be claimed again, and release is a no-op.
	far := later.Add(time.Hour)
	if err := s.ClaimDelivery(ctx, "req-1", far, far.Add(lease)); !errors.Is(err, domain.ErrDeliveryNotClaimable) {
		t.Fatalf("claim after sent = %v", err)
	}
	if err := s.ReleaseDelivery(ctx, "req-1"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Get(ctx, "req-1"); got.DeliveryStatus != domain.DeliverySent {
		t.Errorf("release must not undo a delivery: %s", got.DeliveryStatus)
	}
	if err := s.MarkDelivered(ctx, "missing", domain.ChannelSMS, later); !errors.Is(err, domain.ErrOTPNotFound) {
		t.Errorf("MarkDelivered(missing) = %v", err)
	}
}

func TestConcurrentClaimsHaveOneWinner(t *testing.T) {
	s, _, _ := newTestStore(t)
	ctx := context.Background()
	createOTP(t, s, "req-1")

	var wg sync.WaitGroup
	var mu sync.Mutex
	winners := 0
	for range 20 {
		wg.Go(func() {
			if err := s.ClaimDelivery(ctx, "req-1", t0, t0.Add(time.Minute)); err == nil {
				mu.Lock()
				winners++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if winners != 1 {
		t.Fatalf("winners = %d, want 1", winners)
	}
}

func TestAttemptsHistory(t *testing.T) {
	s, _, _ := newTestStore(t)
	ctx := context.Background()
	otp := createOTP(t, s, "req-1")

	attempts := []domain.DeliveryAttempt{
		{RequestID: "req-1", Channel: domain.ChannelSMS, Provider: "fake-sms", Error: "timeout", At: t0.Add(time.Second)},
		{RequestID: "req-1", Channel: domain.ChannelWhatsApp, Provider: "fake-whatsapp", Success: true, At: t0.Add(2 * time.Second)},
	}
	for _, a := range attempts {
		if err := s.RecordAttempt(ctx, a, otp.ExpiresAt); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.ListAttempts(ctx, "req-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != attempts[0] || got[1] != attempts[1] {
		t.Errorf("attempts = %+v, want %+v", got, attempts)
	}
	// The history does not disturb the OTP item itself.
	if _, err := s.Get(ctx, "req-1"); err != nil {
		t.Fatal(err)
	}
}

func TestExpiredItemsAreDeletedByTTL(t *testing.T) {
	s, _, _ := newTestStore(t)
	ctx := context.Background()
	past := time.Now().Add(-time.Hour)
	otp, err := domain.NewOTP("req-expired", "client-a", "+33612345678", domain.ChannelSMS, []byte{1}, past)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Create(ctx, otp); err != nil {
		t.Fatal(err)
	}
	createOTP(t, s, "req-live")

	// TTL deletion is asynchronous (and can take much longer on real AWS,
	// which is why the use cases also check the expiry themselves).
	deadline := time.Now().Add(60 * time.Second)
	for {
		_, err := s.Get(ctx, "req-expired")
		if errors.Is(err, domain.ErrOTPNotFound) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("expired item still present after 60s")
		}
		time.Sleep(500 * time.Millisecond)
	}
	if _, err := s.Get(ctx, "req-live"); err != nil {
		t.Errorf("live item must survive: %v", err)
	}
}
