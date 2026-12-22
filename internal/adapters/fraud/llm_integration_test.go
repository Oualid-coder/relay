//go:build integration

package fraud

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"relay/internal/app"
)

// TestRealModel calls the Anthropic API. It is skipped unless
// ANTHROPIC_API_KEY is set: it needs an account and costs a few tokens.
func TestRealModel(t *testing.T) {
	if os.Getenv("ANTHROPIC_API_KEY") == "" {
		t.Skip("ANTHROPIC_API_KEY is not set")
	}
	h := NewHeuristic(DefaultConfig())
	llm := NewLLM(h, os.Getenv("FRAUD_LLM_MODEL"), 30*time.Second, slog.New(slog.NewTextHandler(os.Stderr, nil)))

	// A scripted walk through a risky range: the heuristics block it, the
	// model should not find it legitimate.
	var last app.FraudAssessment
	for i := range 5 {
		var err error
		last, err = llm.Score(context.Background(), input("pumper", fmt.Sprintf("+8811000000%d", i), time.Now()))
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("assessment: %+v", last)
	if last.Scorer != ScorerLLM {
		t.Fatalf("the model was not used (fallback): %+v", last)
	}
	if last.Decision == app.FraudAllow {
		t.Errorf("a walk through a risky range was allowed: %+v", last)
	}
}
