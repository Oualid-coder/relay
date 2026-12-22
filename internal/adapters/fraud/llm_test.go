package fraud

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"

	"relay/internal/app"
)

// fakeAPI stands in for client.Messages: unit tests make no network call.
type fakeAPI struct {
	respond func(ctx context.Context, body anthropic.MessageNewParams) (*anthropic.Message, error)
	calls   int
	last    anthropic.MessageNewParams
}

func (f *fakeAPI) New(ctx context.Context, body anthropic.MessageNewParams, _ ...option.RequestOption) (*anthropic.Message, error) {
	f.calls++
	f.last = body
	return f.respond(ctx, body)
}

// message builds an API response the way the SDK decodes it from the wire.
func message(t *testing.T, stopReason, text string) *anthropic.Message {
	t.Helper()
	raw, _ := json.Marshal(map[string]any{
		"id": "msg_test", "type": "message", "role": "assistant", "model": DefaultModel,
		"stop_reason": stopReason,
		"content":     []map[string]any{{"type": "text", "text": text}},
		"usage":       map[string]any{"input_tokens": 300, "output_tokens": 40},
	})
	var m anthropic.Message
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return &m
}

func answering(t *testing.T, stopReason, text string) *fakeAPI {
	return &fakeAPI{respond: func(context.Context, anthropic.MessageNewParams) (*anthropic.Message, error) {
		return message(t, stopReason, text), nil
	}}
}

func newTestLLM(api messages) *LLM {
	return newLLM(NewHeuristic(DefaultConfig()), api, "", 200*time.Millisecond, slog.New(slog.DiscardHandler))
}

// suspicious is a request the heuristics challenge (risky prefix, 0.5).
var suspicious = input("client-a", "+88112345678", t0)

func TestCleanRequestsNeverReachTheModel(t *testing.T) {
	api := answering(t, "end_turn", `{"decision":"block","score":1,"reasons":["x"]}`)
	a, err := newTestLLM(api).Score(context.Background(), input("client-a", "+33612345678", t0))
	if err != nil || a.Decision != app.FraudAllow || a.Scorer != ScorerHeuristic {
		t.Fatalf("assessment = %+v, err = %v", a, err)
	}
	if api.calls != 0 {
		t.Fatalf("model called %d times for a request with no signal", api.calls)
	}
}

func TestModelDecisionIsUsedForSuspiciousRequests(t *testing.T) {
	api := answering(t, "end_turn", `{"decision":"block","score":0.93,"reasons":["premium_range","scripted_pattern"]}`)
	a, err := newTestLLM(api).Score(context.Background(), suspicious)
	if err != nil {
		t.Fatal(err)
	}
	if a.Decision != app.FraudBlock || a.Score != 0.93 || a.Scorer != ScorerLLM || len(a.Reasons) != 2 {
		t.Fatalf("assessment = %+v, want the model's block", a)
	}

	// What was sent: the configured model, structured output, and signals
	// without the phone number.
	if api.last.Model != DefaultModel {
		t.Errorf("model = %q", api.last.Model)
	}
	sent, _ := json.Marshal(api.last)
	if strings.Contains(string(sent), "12345678") {
		t.Errorf("the request leaks the phone number: %s", sent)
	}
	for _, want := range []string{`"json_schema"`, `"effort":"low"`, `+8811`, `prefix_is_on_risky_list`} {
		if !strings.Contains(string(sent), want) {
			t.Errorf("request misses %s: %s", want, sent)
		}
	}
}

func TestModelCanClearAFalsePositive(t *testing.T) {
	api := answering(t, "end_turn", `{"decision":"allow","score":0.2,"reasons":["single_request"]}`)
	a, _ := newTestLLM(api).Score(context.Background(), suspicious)
	if a.Decision != app.FraudAllow || a.Scorer != ScorerLLM {
		t.Fatalf("assessment = %+v", a)
	}
}

func TestFallbackToHeuristics(t *testing.T) {
	cases := map[string]*fakeAPI{
		"api error": {respond: func(context.Context, anthropic.MessageNewParams) (*anthropic.Message, error) {
			return nil, errors.New("connection refused")
		}},
		"timeout": {respond: func(ctx context.Context, _ anthropic.MessageNewParams) (*anthropic.Message, error) {
			<-ctx.Done() // slower than the scorer's deadline
			return nil, ctx.Err()
		}},
		"refusal":            answering(t, "refusal", ""),
		"truncated":          answering(t, "max_tokens", `{"decision":"blo`),
		"not json":           answering(t, "end_turn", "I think this is fraud."),
		"unknown decision":   answering(t, "end_turn", `{"decision":"escalate","score":0.9,"reasons":[]}`),
		"score out of range": answering(t, "end_turn", `{"decision":"block","score":7,"reasons":[]}`),
		"negative score":     answering(t, "end_turn", `{"decision":"allow","score":-0.1,"reasons":[]}`),
		"missing field":      answering(t, "end_turn", `{"decision":"block","reasons":[]}`),
		"wrong type":         answering(t, "end_turn", `{"decision":"block","score":"high","reasons":[]}`),
		"no content at all": {respond: func(context.Context, anthropic.MessageNewParams) (*anthropic.Message, error) {
			return &anthropic.Message{StopReason: anthropic.StopReasonEndTurn}, nil
		}},
		"json array, no object": answering(t, "end_turn", `["block"]`),
	}
	for name, api := range cases {
		t.Run(name, func(t *testing.T) {
			start := time.Now()
			a, err := newTestLLM(api).Score(context.Background(), suspicious)
			if err != nil {
				t.Fatalf("the scorer must never fail: %v", err)
			}
			if a.Scorer != ScorerHeuristic || a.Decision != app.FraudChallenge || a.Score != 0.5 {
				t.Fatalf("assessment = %+v, want the heuristic challenge", a)
			}
			if api.calls != 1 {
				t.Errorf("calls = %d, want exactly one (no retry)", api.calls)
			}
			if elapsed := time.Since(start); elapsed > 2*time.Second {
				t.Errorf("took %s: the timeout did not bound the call", elapsed)
			}
		})
	}
}

func TestLongReasonsAreTrimmed(t *testing.T) {
	long := strings.Repeat("x", 500)
	api := answering(t, "end_turn", `{"decision":"challenge","score":0.6,"reasons":["a","b","c","d","e","f","`+long+`"]}`)
	a, _ := newTestLLM(api).Score(context.Background(), suspicious)
	if a.Scorer != ScorerLLM || len(a.Reasons) != 5 {
		t.Fatalf("assessment = %+v, want 5 reasons at most", a)
	}
}
