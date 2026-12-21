package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

const exposition = `# HELP relay_channel_fallbacks_total Switches from one channel to the next.
# TYPE relay_channel_fallbacks_total counter
relay_channel_fallbacks_total{from="sms",to="whatsapp"} 12
relay_channel_fallbacks_total{from="whatsapp",to="email"} 3
relay_send_attempts_total{outcome="success",provider="fake-sms"} 40
relay_send_attempts_total{outcome="transient_error",provider="fake-sms"} 7
relay_delivery_failures_total 2
relay_delivery_latency_seconds_bucket{le="+Inf"} 99
`

func TestScrapeAndSum(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(exposition))
	}))
	defer srv.Close()

	s, err := scrape(context.Background(), srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		labels []string
		want   float64
	}{
		{"relay_channel_fallbacks_total", nil, 15},
		{"relay_channel_fallbacks_total", []string{`from="sms"`, `to="whatsapp"`}, 12},
		{"relay_send_attempts_total", []string{`outcome="transient_error"`}, 7},
		{"relay_send_attempts_total", nil, 47},
		{"relay_delivery_failures_total", nil, 2},
		{"relay_delivery_latency_seconds", nil, 0}, // _bucket is another metric
		{"relay_unknown_total", nil, 0},
	}
	for _, c := range cases {
		if got := s.sum(c.name, c.labels...); got != c.want {
			t.Errorf("sum(%s, %v) = %v, want %v", c.name, c.labels, got, c.want)
		}
	}
}

func TestPercentile(t *testing.T) {
	var sorted []time.Duration
	for i := 1; i <= 100; i++ {
		sorted = append(sorted, time.Duration(i)*time.Millisecond)
	}
	if got := percentile(sorted, 0.5); got != 51*time.Millisecond {
		t.Errorf("p50 = %v", got)
	}
	if got := percentile(sorted, 0.99); got != 100*time.Millisecond {
		t.Errorf("p99 = %v", got)
	}
	if got := percentile(sorted[:1], 0.95); got != time.Millisecond {
		t.Errorf("single sample = %v", got)
	}
}

func TestRandomDigits(t *testing.T) {
	a, err := randomDigits(9)
	if err != nil || len(a) != 9 {
		t.Fatalf("randomDigits = %q, %v", a, err)
	}
	b, _ := randomDigits(9)
	if a == b {
		t.Error("two draws should differ")
	}
}
