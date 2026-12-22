package fraud

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"relay/internal/app"
	"relay/internal/domain"
)

var t0 = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func input(client, phone string, at time.Time) app.FraudInput {
	return app.FraudInput{ClientID: client, Phone: phone, Channel: domain.ChannelSMS, At: at}
}

func score(t *testing.T, h *Heuristic, in app.FraudInput) app.FraudAssessment {
	t.Helper()
	a, err := h.Score(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestOrdinaryRequestIsAllowed(t *testing.T) {
	h := NewHeuristic(DefaultConfig())
	a := score(t, h, input("client-a", "+33612345678", t0))
	if a.Decision != app.FraudAllow || a.Score != 0 || len(a.Reasons) != 0 || a.Scorer != ScorerHeuristic {
		t.Fatalf("assessment = %+v, want a clean allow", a)
	}
}

func TestRiskyPrefixAloneIsChallenged(t *testing.T) {
	h := NewHeuristic(DefaultConfig())
	a := score(t, h, input("client-a", "+88112345678", t0))
	if a.Decision != app.FraudChallenge || !slices.Contains(a.Reasons, ReasonRiskyPrefix) {
		t.Fatalf("assessment = %+v, want challenge for risky_prefix", a)
	}
}

func TestSequentialNumbersEscalateFromAllowToBlock(t *testing.T) {
	h := NewHeuristic(DefaultConfig())
	var decisions []app.FraudDecision
	for i := range 12 {
		a := score(t, h, input("pumper", fmt.Sprintf("+336000000%02d", i), t0.Add(time.Duration(i)*time.Second)))
		decisions = append(decisions, a.Decision)
	}
	// 0-2 neighbours: allow. 3-8: challenge (0.6). 9 and more: block (0.9).
	want := []app.FraudDecision{
		app.FraudAllow, app.FraudAllow, app.FraudAllow,
		app.FraudChallenge, app.FraudChallenge, app.FraudChallenge, app.FraudChallenge, app.FraudChallenge, app.FraudChallenge,
		app.FraudBlock, app.FraudBlock, app.FraudBlock,
	}
	if !slices.Equal(decisions, want) {
		t.Fatalf("decisions = %v\nwant      %v", decisions, want)
	}
}

func TestSequentialWalkOnARiskyRangeIsBlockedSooner(t *testing.T) {
	h := NewHeuristic(DefaultConfig())
	var last app.FraudAssessment
	for i := range 4 {
		last = score(t, h, input("pumper", fmt.Sprintf("+8811000000%d", i), t0))
	}
	// 0.5 (prefix) + 0.6 (three neighbours), capped at 1.
	if last.Decision != app.FraudBlock || last.Score != 1 {
		t.Fatalf("assessment = %+v, want block with score 1", last)
	}
}

func TestHistoryIsPerClient(t *testing.T) {
	h := NewHeuristic(DefaultConfig())
	for i := range 10 {
		score(t, h, input("pumper", fmt.Sprintf("+3360000000%d", i), t0))
	}
	a := score(t, h, input("honest", "+33600000005", t0))
	if a.Decision != app.FraudAllow {
		t.Fatalf("another client's walk must not taint this one: %+v", a)
	}
}

func TestTheSameNumberRepeatedIsNotAWalk(t *testing.T) {
	h := NewHeuristic(DefaultConfig())
	var last app.FraudAssessment
	for range 10 {
		last = score(t, h, input("client-a", "+33612345678", t0))
	}
	if last.Decision != app.FraudAllow {
		t.Fatalf("resending to one number is the rate limiter's business: %+v", last)
	}
}

func TestHistoryExpiresAfterTheWindow(t *testing.T) {
	h := NewHeuristic(DefaultConfig())
	for i := range 10 {
		score(t, h, input("client-a", fmt.Sprintf("+3360000000%d", i), t0))
	}
	a := score(t, h, input("client-a", "+33600000011", t0.Add(11*time.Minute)))
	if a.Decision != app.FraudAllow {
		t.Fatalf("requests older than the window must be forgotten: %+v", a)
	}
}

func TestAbnormalVolume(t *testing.T) {
	cfg := DefaultConfig()
	cfg.VolumeMax = 50
	h := NewHeuristic(cfg)
	var last app.FraudAssessment
	for i := range 51 {
		// Numbers far apart: only the volume signal can fire.
		last = score(t, h, input("client-a", fmt.Sprintf("+336%08d", i*1000), t0))
		if i < 50 && last.Decision != app.FraudAllow {
			t.Fatalf("request %d: %+v, want allow up to the threshold", i+1, last)
		}
	}
	if last.Decision != app.FraudChallenge || !slices.Contains(last.Reasons, ReasonVolume) {
		t.Fatalf("request 51: %+v, want challenge for abnormal_volume", last)
	}
}

func TestThresholdsAreConfigurable(t *testing.T) {
	cfg := DefaultConfig()
	cfg.RiskyPrefixes = []string{"+4470"}
	cfg.ChallengeAt, cfg.BlockAt = 0.2, 0.5
	h := NewHeuristic(cfg)
	if a := score(t, h, input("c", "+447012345678", t0)); a.Decision != app.FraudBlock {
		t.Fatalf("custom prefix with a lower block threshold: %+v", a)
	}
	if a := score(t, h, input("c", "+88112345678", t0)); a.Decision != app.FraudAllow {
		t.Fatalf("the default list was replaced: %+v", a)
	}
}

func TestSignalsNeverCarryTheFullNumber(t *testing.T) {
	h := NewHeuristic(DefaultConfig())
	_, signals := h.Assess(input("c", "+33612345678", t0))
	if signals.Prefix != "+3361" {
		t.Fatalf("prefix = %q", signals.Prefix)
	}
}

func TestConcurrentScoring(_ *testing.T) { // run under the race detector
	h := NewHeuristic(DefaultConfig())
	done := make(chan struct{})
	for g := range 8 {
		go func() {
			defer func() { done <- struct{}{} }()
			for i := range 200 {
				_, _ = h.Score(context.Background(), input(fmt.Sprintf("client-%d", g%3), fmt.Sprintf("+336%08d", i), t0))
			}
		}()
	}
	for range 8 {
		<-done
	}
}
