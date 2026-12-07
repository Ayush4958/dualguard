package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestOrderHandler_RejectsInvalidRequest(t *testing.T) {
	h := NewOrderHandler(nil, nil, nil)
	req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"customer_id":"cust-1","amount":0}`))
	rec := httptest.NewRecorder()

	h.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request, got %d", rec.Code)
	}
}
