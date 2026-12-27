package httpapi

import (
	"errors"
	"net/http"

	"github.com/jainprakhar845/tomato/internal/auth"
	"github.com/jainprakhar845/tomato/internal/support"
)

type supportHandler struct {
	svc *support.Service
}

type supportAskRequest struct {
	OrderID  string `json:"order_id"`
	Question string `json:"question"`
}

type supportAskResponse struct {
	Answer      string `json:"answer"`
	DelayReason string `json:"delay_reason"`
}

// ask handles POST /api/support/ask for customers and admin (PLAN §7 #9, T22).
//
// OUT-OF-BRIEF: A5, A6 (see docs/ambiguous-not-focused.md).
func (h *supportHandler) ask(w http.ResponseWriter, r *http.Request) {
	principal, ok := auth.PrincipalFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "bearer token required")
		return
	}
	if !isValidUUID(principal.ID) {
		writeError(w, http.StatusUnauthorized, CodeUnauthorized, "invalid bearer token subject")
		return
	}

	var req supportAskRequest
	if err := decodeJSONObject(w, r, maxCreateOrderBodyBytes, &req); err != nil {
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
		return
	}

	result, err := h.svc.Ask(r.Context(), principal, support.AskInput{
		OrderID:  req.OrderID,
		Question: req.Question,
	})
	if err != nil {
		writeSupportError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, supportAskResponse{
		Answer:      result.Answer,
		DelayReason: result.DelayReason,
	})
}

func writeSupportError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, support.ErrValidation):
		writeError(w, http.StatusBadRequest, CodeValidationError, err.Error())
	case errors.Is(err, support.ErrForbidden):
		writeError(w, http.StatusForbidden, CodeForbidden, "not authorized to access support")
	default:
		writeError(w, http.StatusInternalServerError, codeInternalError, "internal server error")
	}
}
