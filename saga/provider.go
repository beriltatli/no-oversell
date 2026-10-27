package saga

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

// Outcome is a payment provider's definite answer.
type Outcome string

const (
	Succeeded Outcome = "succeeded"
	Declined  Outcome = "declined"
)

// Provider calls the payment provider. Every call carries the purchase's
// idempotency key, and the provider answers a repeated key with its first
// answer: that is what makes repeating an ambiguous call safe, and the only
// thing standing between a timeout and a double charge.
type Provider struct {
	URL  string
	HTTP *http.Client
}

type paymentRequest struct {
	IdempotencyKey string `json:"idempotency_key"`
	AmountCents    int64  `json:"amount_cents"`
}

type paymentResponse struct {
	Outcome Outcome `json:"outcome"`
}

// Charge returns an error when the outcome is unknown: a timeout, a
// connection reset, a 5xx. The charge may have happened.
func (p *Provider) Charge(ctx context.Context, key string, amountCents int64) (Outcome, error) {
	return p.call(ctx, "/charges", key, amountCents)
}

func (p *Provider) Refund(ctx context.Context, key string, amountCents int64) (Outcome, error) {
	return p.call(ctx, "/refunds", key, amountCents)
}

func (p *Provider) call(ctx context.Context, path, key string, amountCents int64) (Outcome, error) {
	body, err := json.Marshal(paymentRequest{IdempotencyKey: key, AmountCents: amountCents})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.URL+path, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.HTTP.Do(req)
	if err != nil {
		return "", fmt.Errorf("payment %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("payment %s: status %d", path, resp.StatusCode)
	}
	var r paymentResponse
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return "", fmt.Errorf("payment %s: %w", path, err)
	}
	if r.Outcome != Succeeded && r.Outcome != Declined {
		return "", fmt.Errorf("payment %s: outcome %q", path, r.Outcome)
	}
	return r.Outcome, nil
}
