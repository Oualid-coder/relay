package fraud

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"

	"relay/internal/app"
)

// ScorerLLM is the Scorer name of model decisions.
const ScorerLLM = "llm"

// DefaultModel is the Claude model used when none is configured.
const DefaultModel = "claude-opus-5-6"

// messages is the part of the Anthropic SDK the scorer uses
// (client.Messages). Tests replace it: no network in unit tests.
type messages interface {
	New(ctx context.Context, body anthropic.MessageNewParams, opts ...option.RequestOption) (*anthropic.Message, error)
}

// LLM asks a Claude model for a second opinion on the requests the
// heuristics find suspicious. Requests with no signal at all are allowed
// without a model call, so normal traffic pays neither latency nor tokens.
//
// The model is never a single point of failure: on a timeout, an API error,
// a refusal or an answer that does not validate, the heuristic assessment
// is returned.
type LLM struct {
	heuristic *Heuristic
	api       messages
	model     string
	timeout   time.Duration
	log       *slog.Logger
}

// NewLLM returns a model-backed scorer. The SDK client reads its credentials
// from the environment (ANTHROPIC_API_KEY); the scorer does not retry, the
// heuristics are the fallback.
func NewLLM(heuristic *Heuristic, model string, timeout time.Duration, log *slog.Logger) *LLM {
	client := anthropic.NewClient(option.WithMaxRetries(0))
	return newLLM(heuristic, &client.Messages, model, timeout, log)
}

func newLLM(heuristic *Heuristic, api messages, model string, timeout time.Duration, log *slog.Logger) *LLM {
	if model == "" {
		model = DefaultModel
	}
	return &LLM{heuristic: heuristic, api: api, model: model, timeout: timeout, log: log}
}

const systemPrompt = `You are a fraud analyst for a service that sends one-time passwords (OTP) by SMS, WhatsApp and email on behalf of business clients.

The fraud to detect is SMS pumping (also called artificially inflated traffic): an attacker triggers many OTP messages towards phone numbers he controls or earns revenue on, typically premium or high-cost ranges, often by walking through consecutive numbers of one range.

You receive a JSON object describing one send request and what the same client did recently. You never receive the full phone number. Decide what the service should do:
- "allow": the request looks legitimate.
- "challenge": it is suspicious enough to ask the client for an extra proof that a human is there before sending.
- "block": it is very likely fraud; sending would cost money for nothing.

A risky destination alone is not proof of fraud: real users live there too. Several signals together are much stronger than one. Blocking a legitimate user locks him out of his account, so block only when the evidence is strong.

Answer with the risk score between 0 (legitimate) and 1 (fraud), the decision, and one to three short reasons in snake_case.`

// outputSchema constrains the answer (structured outputs).
var outputSchema = map[string]any{
	"type": "object",
	"properties": map[string]any{
		"decision": map[string]any{"type": "string", "enum": []string{"allow", "challenge", "block"}},
		"score":    map[string]any{"type": "number"},
		"reasons":  map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
	},
	"required":             []string{"decision", "score", "reasons"},
	"additionalProperties": false,
}

// Score implements app.FraudScorer. It never fails.
func (l *LLM) Score(ctx context.Context, in app.FraudInput) (app.FraudAssessment, error) {
	fallback, signals := l.heuristic.Assess(in)
	if fallback.Score == 0 {
		return fallback, nil
	}

	callCtx, cancel := context.WithTimeout(ctx, l.timeout)
	defer cancel()
	assessment, err := l.ask(callCtx, signals)
	if err != nil {
		l.log.WarnContext(ctx, "fraud model unavailable, using the heuristics", "error", err.Error())
		return fallback, nil
	}
	return assessment, nil
}

func (l *LLM) ask(ctx context.Context, signals Signals) (app.FraudAssessment, error) {
	request, err := json.Marshal(signals)
	if err != nil {
		return app.FraudAssessment{}, err
	}
	response, err := l.api.New(ctx, anthropic.MessageNewParams{
		Model:     l.model,
		MaxTokens: 4096,
		System:    []anthropic.TextBlockParam{{Text: systemPrompt}},
		Messages: []anthropic.MessageParam{
			anthropic.NewUserMessage(anthropic.NewTextBlock(string(request))),
		},
		OutputConfig: anthropic.OutputConfigParam{
			// A small classification on a tight deadline.
			Effort: anthropic.OutputConfigEffortLow,
			Format: anthropic.JSONOutputFormatParam{Schema: outputSchema},
		},
	})
	if err != nil {
		return app.FraudAssessment{}, describe(err)
	}
	// Anything but a complete answer (refusal, truncation, schema failure)
	// is not usable.
	if response.StopReason != anthropic.StopReasonEndTurn {
		return app.FraudAssessment{}, fmt.Errorf("stop reason %q", response.StopReason)
	}
	for _, block := range response.Content {
		if text, ok := block.AsAny().(anthropic.TextBlock); ok {
			return parseAnswer(text.Text)
		}
	}
	return app.FraudAssessment{}, errors.New("no text in the answer")
}

// describe keeps the useful part of an SDK error for the logs.
func describe(err error) error {
	var apiErr *anthropic.Error
	if errors.As(err, &apiErr) {
		switch apiErr.StatusCode {
		case 401, 403:
			return fmt.Errorf("anthropic api: credentials rejected (HTTP %d)", apiErr.StatusCode)
		case 429:
			return errors.New("anthropic api: rate limited (HTTP 429)")
		default:
			return fmt.Errorf("anthropic api: HTTP %d", apiErr.StatusCode)
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.New("anthropic api: timeout")
	}
	return fmt.Errorf("anthropic api: %w", err)
}

// parseAnswer validates the model's JSON. Structured outputs already
// constrain it; the checks below are the ones a schema cannot express, and a
// second line of defence.
func parseAnswer(raw string) (app.FraudAssessment, error) {
	var answer struct {
		Decision *string   `json:"decision"`
		Score    *float64  `json:"score"`
		Reasons  *[]string `json:"reasons"`
	}
	if err := json.Unmarshal([]byte(raw), &answer); err != nil {
		return app.FraudAssessment{}, fmt.Errorf("answer is not valid JSON: %w", err)
	}
	if answer.Decision == nil || answer.Score == nil || answer.Reasons == nil {
		return app.FraudAssessment{}, errors.New("answer misses a field")
	}
	decision := app.FraudDecision(*answer.Decision)
	if decision != app.FraudAllow && decision != app.FraudChallenge && decision != app.FraudBlock {
		return app.FraudAssessment{}, fmt.Errorf("unknown decision %q", *answer.Decision)
	}
	if *answer.Score < 0 || *answer.Score > 1 {
		return app.FraudAssessment{}, fmt.Errorf("score %v out of range", *answer.Score)
	}
	reasons := *answer.Reasons
	if len(reasons) > 5 {
		reasons = reasons[:5]
	}
	for i, reason := range reasons {
		if len(reason) > 80 {
			reasons[i] = reason[:80]
		}
	}
	return app.FraudAssessment{Decision: decision, Score: *answer.Score, Reasons: reasons, Scorer: ScorerLLM}, nil
}
