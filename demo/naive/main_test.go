package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestShouldDrop(t *testing.T) {
	if shouldDrop(1, 0) {
		t.Fatal("rate 0 must never drop")
	}
	if !shouldDrop(1, 1.0) {
		t.Fatal("rate 1.0 must always drop")
	}

	var drops int
	for i := int64(1); i <= 100; i++ {
		if shouldDrop(i, 0.2) {
			drops++
		}
	}
	if drops < 15 || drops > 25 {
		t.Fatalf("expected ~20 drops at rate 0.2 over 100 calls, got %d", drops)
	}
}

func TestNaiveHandler_RejectsInvalidRequest(t *testing.T) {
	h := NewNaiveHandler(nil, nil, "orders.naive.placed", ChaosConfig{}, nil)
	req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"customer_id":""}`))
	rec := httptest.NewRecorder()

	h.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request, got %d", rec.Code)
	}
}
