package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"relay/internal/domain"
	"relay/internal/resilience"
)

// Route is a provider and the circuit breaker guarding it.
type Route struct {
	Sender  ChannelSender
	Breaker *resilience.Breaker
}

// Dispatcher sends a message through the first channel that works:
//
//   - each provider is retried on transient errors, with jittered
//     exponential backoff, up to MaxAttempts calls;
//   - permanent errors are never retried;
//   - a provider whose breaker is open is skipped without being called;
//   - when a channel is exhausted or skipped, the next one in the fallback
//     order takes over.
type Dispatcher struct {
	Routes map[domain.Channel]Route
	// MaxAttempts is the maximum number of calls per provider (1 = no retry).
	MaxAttempts int
	Backoff     resilience.Backoff
	// SendTimeout bounds each call to a provider.
	SendTimeout time.Duration
	// Sleep waits between retries. Nil uses a real, context-aware sleep.
	Sleep   func(ctx context.Context, d time.Duration) error
	Clock   Clock
	Metrics Metrics
	Log     *slog.Logger
}

// NewRoutes builds one route per sender, each with its own breaker reporting
// its transitions to the logs and the metrics.
func NewRoutes(senders []ChannelSender, cfg resilience.BreakerConfig, metrics Metrics, log *slog.Logger) map[domain.Channel]Route {
	routes := make(map[domain.Channel]Route, len(senders))
	for _, sender := range senders {
		provider := sender.Provider()
		c := cfg
		c.OnStateChange = func(from, to resilience.State) {
			log.Warn("circuit breaker state changed", "provider", provider, "from", from.String(), "to", to.String())
			metrics.BreakerState(provider, to)
		}
		metrics.BreakerState(provider, resilience.Closed)
		routes[sender.Channel()] = Route{Sender: sender, Breaker: resilience.NewBreaker(c)}
	}
	return routes
}

// Dispatch delivers msg, starting with the preferred channel. It returns the
// channel that succeeded and every attempt made. The error is
// ErrAllChannelsFailed when nothing worked, or the context error when the
// caller gave up.
func (d *Dispatcher) Dispatch(ctx context.Context, preferred domain.Channel, msg OutboundMessage) (domain.Channel, []domain.DeliveryAttempt, error) {
	var attempts []domain.DeliveryAttempt
	var previous domain.Channel

	for _, channel := range domain.FallbackOrder(preferred) {
		route, ok := d.Routes[channel]
		if !ok {
			continue
		}
		if previous != "" {
			d.Metrics.Fallback(previous, channel)
			d.Log.WarnContext(ctx, "falling back to next channel",
				"request_id", msg.IdempotencyKey, "from", string(previous), "to", string(channel))
		}
		previous = channel

		if !route.Breaker.Allow() {
			d.Metrics.BreakerRejected(route.Sender.Provider())
			d.Log.InfoContext(ctx, "provider skipped: circuit breaker open",
				"request_id", msg.IdempotencyKey, "provider", route.Sender.Provider())
			continue
		}

		err := d.callWithRetries(ctx, route, msg, &attempts)
		if err == nil {
			return channel, attempts, nil
		}
		if ctx.Err() != nil {
			// The caller is shutting down: do not burn the other channels.
			return "", attempts, ctx.Err()
		}
	}
	return "", attempts, ErrAllChannelsFailed
}

// callWithRetries calls one provider until it succeeds, fails permanently,
// exhausts MaxAttempts or sees its breaker open. The breaker has already
// allowed the first call.
func (d *Dispatcher) callWithRetries(ctx context.Context, route Route, msg OutboundMessage, attempts *[]domain.DeliveryAttempt) error {
	provider := route.Sender.Provider()
	maxAttempts := max(d.MaxAttempts, 1)

	for attempt := 0; ; attempt++ {
		if attempt > 0 && !route.Breaker.Allow() {
			d.Metrics.BreakerRejected(provider)
			return fmt.Errorf("%s: circuit breaker opened while retrying", provider)
		}

		sendCtx, cancel := context.WithTimeout(ctx, d.SendTimeout)
		start := d.Clock.Now()
		err := route.Sender.Send(sendCtx, msg)
		cancel()
		end := d.Clock.Now()

		if ctx.Err() != nil {
			// Interrupted by a shutdown: this says nothing about the
			// provider's health.
			route.Breaker.Cancel()
			return ctx.Err()
		}

		outcome := OutcomeSuccess
		switch {
		case errors.Is(err, ErrPermanent):
			outcome = OutcomePermanentError
		case err != nil:
			outcome = OutcomeTransientError
		}
		// A permanent error is an answer: the provider is up.
		route.Breaker.Record(outcome != OutcomeTransientError)
		d.Metrics.SendAttempt(provider, outcome, end.Sub(start))

		record := domain.DeliveryAttempt{
			RequestID: msg.IdempotencyKey,
			Channel:   route.Sender.Channel(),
			Provider:  provider,
			Success:   err == nil,
			At:        end,
		}
		if err != nil {
			record.Error = err.Error()
		}
		*attempts = append(*attempts, record)

		if outcome != OutcomeTransientError || attempt+1 >= maxAttempts {
			return err
		}

		delay := d.Backoff.Delay(attempt)
		d.Metrics.Retry(provider)
		d.Log.InfoContext(ctx, "retrying provider",
			"request_id", msg.IdempotencyKey, "provider", provider,
			"attempt", attempt+1, "backoff", delay.String(), "error", err)
		if err := d.sleep(ctx, delay); err != nil {
			return err
		}
	}
}

func (d *Dispatcher) sleep(ctx context.Context, delay time.Duration) error {
	if d.Sleep != nil {
		return d.Sleep(ctx, delay)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
