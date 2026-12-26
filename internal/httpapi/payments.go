package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"

	"github.com/jainprakhar845/tomato/internal/payments"
)

const maxWebhookBodyBytes = 1 << 20 // 1 MiB

type paymentsHandler struct {
	svc *payments.Service
}

type webhookDataDTO struct {
	OrderID string          `json:"order_id"`
	Amount  json.RawMessage `json:"amount"`
}

// webhookRequest matches the exact contract in docs/BRIEF.md:
// {"id", "type": "payment.succeeded", "data": {"order_id", "amount"}}
type webhookRequest struct {
	ID   string         `json:"id"`
	Type string         `json:"type"`
	Data webhookDataDTO `json:"data"`
}

type webhookResponse struct {
	Received bool   `json:"received"`
	Outcome  string `json:"outcome"`
}

func (h *paymentsHandler) webhook(w http.ResponseWriter, r *http.Request) {
	// Read the exact raw body once before any JSON decoding so HMAC-SHA256
	// verification always runs over the bytes the provider signed (PLAN §9).
	r.Body = http.MaxBytesReader(w, r.Body, maxWebhookBodyBytes)
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, CodeValidationError, "failed to read webhook request body")
		return
	}

	if err := h.svc.Verify(r.Header.Get("X-Signature"), rawBody); err != nil {
		writeWebhookError(w, err)
		return
	}

	req, err := decodeWebhookJSON(rawBody)
	if err != nil {
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
		return
	}

	eventType := strings.TrimSpace(req.Type)
	orderID := strings.TrimSpace(req.Data.OrderID)
	rawAmount := ""
	if eventType == payments.EventPaymentSucceeded {
		if !isValidUUID(orderID) {
			writeError(w, http.StatusBadRequest, CodeValidationError, "data.order_id must be a valid UUID")
			return
		}
		trimmedAmount := strings.TrimSpace(string(req.Data.Amount))
		if trimmedAmount == "" || !isJSONNumber(trimmedAmount) {
			writeError(w, http.StatusBadRequest, CodeValidationError, "data.amount must be a JSON number")
			return
		}
		rawAmount = trimmedAmount
	}

	outcome, err := h.svc.ProcessWebhook(r.Context(), payments.WebhookEvent{
		ID:        req.ID,
		Type:      req.Type,
		OrderID:   orderID,
		RawAmount: rawAmount,
	})
	if err != nil {
		writeWebhookError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, webhookResponse{
		Received: true,
		Outcome:  outcome,
	})
}

func decodeWebhookJSON(rawBody []byte) (webhookRequest, error) {
	dec := json.NewDecoder(bytes.NewReader(rawBody))
	raw := json.RawMessage{}
	if err := dec.Decode(&raw); err != nil {
		return webhookRequest{}, errors.New("request body must be valid JSON")
	}
	trimmed := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(trimmed, "{") {
		return webhookRequest{}, errors.New("request body must be a JSON object")
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return webhookRequest{}, errors.New("request body must contain a single JSON object")
	}
	var req webhookRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return webhookRequest{}, errors.New("request body has invalid field types")
	}
	return req, nil
}

func isJSONNumber(s string) bool {
	if s == "" {
		return false
	}
	c := s[0]
	if (c < '0' || c > '9') && c != '-' {
		return false
	}
	return json.Valid([]byte(s))
}

func writeWebhookError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, payments.ErrMalformedSignature):
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
	case errors.Is(err, payments.ErrStaleTimestamp):
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, err.Error())
	case errors.Is(err, payments.ErrInvalidSignature):
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, err.Error())
	case errors.Is(err, payments.ErrValidation):
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
	case errors.Is(err, payments.ErrUnsupportedType):
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
	case errors.Is(err, payments.ErrOrderNotFound):
		writeError(w, http.StatusNotFound, CodeNotFound, "order not found")
	case errors.Is(err, payments.ErrIllegalState):
		writeError(w, http.StatusConflict, CodeIllegalTransition, err.Error())
	default:
		log.Printf("payments: webhook error: %v", err)
		writeError(w, http.StatusInternalServerError, codeInternalError, "internal server error")
	}
}
