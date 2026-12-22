package app

import (
	"context"
	"time"

	"relay/internal/domain"
)

// FraudDecision is what to do with a send request.
type FraudDecision string

// Fraud decisions, from the least to the most severe.
const (
	FraudAllow     FraudDecision = "allow"
	FraudChallenge FraudDecision = "challenge" // ask the client for an extra proof (e.g. a CAPTCHA) first
	FraudBlock     FraudDecision = "block"
)

// FraudInput is what a scorer knows about a send request.
type FraudInput struct {
	ClientID string
	Phone    string
	Channel  domain.Channel
	At       time.Time
}

// FraudAssessment is the outcome of a scorer.
type FraudAssessment struct {
	Decision FraudDecision
	// Score is the estimated risk, from 0 (legitimate) to 1 (fraud).
	Score float64
	// Reasons are short machine-readable explanations, for the logs.
	Reasons []string
	// Scorer names the adapter that took the decision.
	Scorer string
}

// FraudScorer estimates whether a send request is fraudulent (SMS pumping:
// an attacker triggers OTPs towards numbers he earns money on). It is the
// outbound port behind which heuristics or a model can sit.
type FraudScorer interface {
	Score(ctx context.Context, in FraudInput) (FraudAssessment, error)
}
