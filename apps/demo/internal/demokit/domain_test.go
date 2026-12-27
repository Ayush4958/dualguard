package demokit_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Ayush4958/dualguard/apps/demo/internal/demokit"
)

func TestParseCreateOrderRequest(t *testing.T) {
	t.Run("accepts amount field", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"customer_id":"cust-1","amount":99.5,"items":["a","b"]}`))
		ord, err := demokit.ParseCreateOrderRequest(req)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ord.CustomerID != "cust-1" || ord.Amount != 99.5 || len(ord.Items) != 2 || ord.ID == "" {
			t.Fatalf("unexpected order parsed: %+v", ord)
		}
	})

	t.Run("accepts total_amount alias", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"customer_id":"cust-01","total_amount":149.50,"items":["item-A"]}`))
		ord, err := demokit.ParseCreateOrderRequest(req)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ord.Amount != 149.50 || ord.Status != "PLACED" {
			t.Fatalf("unexpected order parsed: %+v", ord)
		}
		evt := ord.ToEvent()
		if evt.OrderID != ord.ID || evt.Amount != 149.50 {
			t.Fatalf("unexpected event payload: %+v", evt)
		}
	})

	t.Run("rejects invalid payloads", func(t *testing.T) {
		cases := []string{
			`{bad json}`,
			`{"customer_id":"","amount":10}`,
			`{"customer_id":"c1","amount":0}`,
			`{"customer_id":"c1","total_amount":-5}`,
		}
		for _, body := range cases {
			req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(body))
			if _, err := demokit.ParseCreateOrderRequest(req); err == nil {
				t.Fatalf("expected error for body %s", body)
			}
		}
	})
}

func TestSplitCSV(t *testing.T) {
	got := demokit.SplitCSV(" localhost:9092 , , kafka:29092 ")
	if len(got) != 2 || got[0] != "localhost:9092" || got[1] != "kafka:29092" {
		t.Fatalf("unexpected SplitCSV result: %v", got)
	}
}
