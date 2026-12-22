// Package fraud holds the adapters of the app.FraudScorer port: a
// deterministic heuristic scorer (default, no network) and an optional
// model-backed scorer that falls back to the heuristics.
package fraud

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"

	"relay/internal/app"
)

// Config tunes the heuristic scorer. Every threshold is configurable
// (FRAUD_* environment variables).
type Config struct {
	// RiskyPrefixes are E.164 prefixes that cost a lot to reach and are
	// classic SMS pumping destinations.
	RiskyPrefixes []string
	// Window is how far back the per-client history goes.
	Window time.Duration
	// SequentialDistance is how close two numbers must be to count as
	// neighbours (+33600000001 and +33600000042 are 41 apart).
	SequentialDistance int64
	// SequentialMin is the number of neighbours, within Window, from which
	// a request looks like a walk through a number range.
	SequentialMin int
	// VolumeMax is the number of requests per client within Window above
	// which the volume is abnormal.
	VolumeMax int
	// ChallengeAt and BlockAt are the scores from which the decision is
	// challenge and block.
	ChallengeAt float64
	BlockAt     float64
}

// DefaultConfig returns the default thresholds. The default risky prefixes
// are non-geographic ranges (satellite, international networks, premium
// rate), not countries.
func DefaultConfig() Config {
	return Config{
		RiskyPrefixes:      []string{"+881", "+882", "+883", "+979"},
		Window:             10 * time.Minute,
		SequentialDistance: 100,
		SequentialMin:      3,
		VolumeMax:          1000,
		ChallengeAt:        0.5,
		BlockAt:            0.8,
	}
}

// Weights of the signals. They add up, capped at 1.
const (
	weightRiskyPrefix      = 0.5
	weightSequential       = 0.6
	weightSequentialStrong = 0.9 // three times the minimum: a scripted walk
	weightVolume           = 0.5
)

// Reasons reported by the heuristics.
const (
	ReasonRiskyPrefix = "risky_prefix"
	ReasonSequential  = "sequential_numbers"
	ReasonVolume      = "abnormal_volume"
)

// maxHistory bounds the memory used per client.
const maxHistory = 5000

// ScorerHeuristic is the Scorer name of heuristic decisions.
const ScorerHeuristic = "heuristic"

// Signals are the raw observations behind a heuristic score. The model-backed
// scorer sends them, instead of the phone number, to the model.
type Signals struct {
	// Prefix is the first digits of the number: enough to tell the
	// destination, not the subscriber.
	Prefix          string  `json:"destination_prefix"`
	RiskyPrefix     bool    `json:"prefix_is_on_risky_list"`
	Neighbours      int     `json:"nearby_numbers_requested_by_client_in_window"`
	RequestsInWin   int     `json:"client_requests_in_window"`
	WindowSeconds   int     `json:"window_seconds"`
	VolumeThreshold int     `json:"abnormal_volume_threshold"`
	Channel         string  `json:"channel"`
	HeuristicScore  float64 `json:"heuristic_score"`
}

type event struct {
	at     time.Time
	number int64
}

// Heuristic scores requests with three signals: risky destination prefixes,
// bursts towards neighbouring numbers and abnormal volume per client. Its
// history lives in memory, per API instance.
type Heuristic struct {
	cfg Config

	mu      sync.Mutex
	history map[string][]event // by client id, oldest first
}

// NewHeuristic returns a heuristic scorer.
func NewHeuristic(cfg Config) *Heuristic {
	return &Heuristic{cfg: cfg, history: map[string][]event{}}
}

// Score implements app.FraudScorer. It never fails.
func (h *Heuristic) Score(_ context.Context, in app.FraudInput) (app.FraudAssessment, error) {
	assessment, _ := h.Assess(in)
	return assessment, nil
}

// Assess scores the request, records it in the client's history and also
// returns the signals it observed.
func (h *Heuristic) Assess(in app.FraudInput) (app.FraudAssessment, Signals) {
	number, _ := strconv.ParseInt(strings.TrimPrefix(in.Phone, "+"), 10, 64)
	neighbours, requests := h.observe(in.ClientID, event{at: in.At, number: number})

	signals := Signals{
		Prefix:          prefixOf(in.Phone),
		Neighbours:      neighbours,
		RequestsInWin:   requests,
		WindowSeconds:   int(h.cfg.Window.Seconds()),
		VolumeThreshold: h.cfg.VolumeMax,
		Channel:         string(in.Channel),
	}
	var score float64
	var reasons []string
	for _, prefix := range h.cfg.RiskyPrefixes {
		if prefix != "" && strings.HasPrefix(in.Phone, prefix) {
			signals.RiskyPrefix = true
			score += weightRiskyPrefix
			reasons = append(reasons, ReasonRiskyPrefix)
			break
		}
	}
	switch {
	case neighbours >= 3*h.cfg.SequentialMin:
		score += weightSequentialStrong
		reasons = append(reasons, ReasonSequential)
	case neighbours >= h.cfg.SequentialMin:
		score += weightSequential
		reasons = append(reasons, ReasonSequential)
	}
	if requests > h.cfg.VolumeMax {
		score += weightVolume
		reasons = append(reasons, ReasonVolume)
	}
	score = min(score, 1)
	signals.HeuristicScore = score

	return app.FraudAssessment{
		Decision: h.Decide(score),
		Score:    score,
		Reasons:  reasons,
		Scorer:   ScorerHeuristic,
	}, signals
}

// Decide maps a score to a decision with the configured thresholds.
func (h *Heuristic) Decide(score float64) app.FraudDecision {
	switch {
	case score >= h.cfg.BlockAt:
		return app.FraudBlock
	case score >= h.cfg.ChallengeAt:
		return app.FraudChallenge
	}
	return app.FraudAllow
}

// observe appends e to the client's history and returns how many earlier
// requests in the window targeted a neighbouring number, and how many
// requests the window holds, e included.
func (h *Heuristic) observe(clientID string, e event) (neighbours, requests int) {
	h.mu.Lock()
	defer h.mu.Unlock()

	events := h.history[clientID]
	cutoff := e.at.Add(-h.cfg.Window)
	first := 0
	for first < len(events) && events[first].at.Before(cutoff) {
		first++
	}
	events = events[first:]
	for _, past := range events {
		if distance := past.number - e.number; distance != 0 && distance >= -h.cfg.SequentialDistance && distance <= h.cfg.SequentialDistance {
			neighbours++
		}
	}
	events = append(events, e)
	if len(events) > maxHistory {
		events = events[len(events)-maxHistory:]
	}
	// Copy so the backing array of dropped events can be collected.
	h.history[clientID] = append([]event(nil), events...)
	return neighbours, len(events)
}

// prefixOf keeps the "+" and the first four digits.
func prefixOf(phone string) string {
	if len(phone) > 5 {
		return phone[:5]
	}
	return phone
}
