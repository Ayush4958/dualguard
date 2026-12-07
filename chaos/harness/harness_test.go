package harness

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	toxiproxy "github.com/Shopify/toxiproxy/v2/client"
)

func TestProxyController_ToxicLifecycle(t *testing.T) {
	var (
		mu      sync.Mutex
		proxies = make(map[string]toxiproxy.Proxy)
		toxics  = make(map[string]map[string]toxiproxy.Toxic)
		resetCt int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		path := r.URL.Path
		switch {
		case path == "/version" && r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`{"version":"2.12.0"}`))
		case path == "/reset" && r.Method == http.MethodPost:
			resetCt++
			for k := range toxics {
				toxics[k] = make(map[string]toxiproxy.Toxic)
			}
			w.WriteHeader(http.StatusNoContent)
		case path == "/proxies" && r.Method == http.MethodPost:
			var p toxiproxy.Proxy
			if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			proxies[p.Name] = p
			toxics[p.Name] = make(map[string]toxiproxy.Toxic)
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(p)
		case strings.HasPrefix(path, "/proxies/"):
			rest := strings.TrimPrefix(path, "/proxies/")
			parts := strings.Split(rest, "/")
			name := parts[0]

			switch {
			case len(parts) == 1 && r.Method == http.MethodGet:
				p, ok := proxies[name]
				if !ok {
					http.NotFound(w, r)
					return
				}
				_ = json.NewEncoder(w).Encode(p)
			case len(parts) == 1 && r.Method == http.MethodPost:
				var p toxiproxy.Proxy
				_ = json.NewDecoder(r.Body).Decode(&p)
				proxies[name] = p
				_ = json.NewEncoder(w).Encode(p)
			case len(parts) == 1 && r.Method == http.MethodDelete:
				delete(proxies, name)
				delete(toxics, name)
				w.WriteHeader(http.StatusNoContent)
			case len(parts) == 2 && parts[1] == "toxics" && r.Method == http.MethodGet:
				var list []toxiproxy.Toxic
				for _, tx := range toxics[name] {
					list = append(list, tx)
				}
				_ = json.NewEncoder(w).Encode(list)
			case len(parts) == 2 && parts[1] == "toxics" && r.Method == http.MethodPost:
				var tx toxiproxy.Toxic
				if err := json.NewDecoder(r.Body).Decode(&tx); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				if toxics[name] == nil {
					toxics[name] = make(map[string]toxiproxy.Toxic)
				}
				toxics[name][tx.Name] = tx
				_ = json.NewEncoder(w).Encode(tx)
			case len(parts) == 3 && parts[1] == "toxics" && r.Method == http.MethodDelete:
				if toxics[name] != nil {
					delete(toxics[name], parts[2])
				}
				w.WriteHeader(http.StatusNoContent)
			default:
				http.NotFound(w, r)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	if _, err := NewProxyController("   "); err == nil {
		t.Fatal("expected empty adminURL error")
	}

	pc, err := NewProxyController(srv.URL)
	if err != nil {
		t.Fatalf("NewProxyController: %v", err)
	}
	if err := pc.Ping(); err != nil {
		t.Fatalf("Ping: %v", err)
	}

	cp, err := pc.EnsureProxy("kafka-proxy", "0.0.0.0:19092", "kafka:29092")
	if err != nil {
		t.Fatalf("EnsureProxy: %v", err)
	}
	if err := cp.InjectBlackhole(); err != nil {
		t.Fatalf("InjectBlackhole: %v", err)
	}
	if err := cp.InjectLatencySpike(800, 1200, 1.0); err != nil {
		t.Fatalf("InjectLatencySpike: %v", err)
	}
	if err := cp.InjectResetPeer(0, 0.35); err != nil {
		t.Fatalf("InjectResetPeer: %v", err)
	}
	if err := cp.ClearToxics(); err != nil {
		t.Fatalf("ClearToxics: %v", err)
	}
	if err := pc.ResetAll(); err != nil {
		t.Fatalf("ResetAll: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if resetCt != 1 {
		t.Fatalf("expected ResetState called once, got %d", resetCt)
	}
	if len(toxics["kafka-proxy"]) != 0 {
		t.Fatalf("expected all toxics cleared, got %v", toxics["kafka-proxy"])
	}
}

func TestManagedProcess_HelperSubprocessStartAndKill(t *testing.T) {
	if os.Getenv("GO_CHAOS_SUBPROCESS_HELPER") == "1" {
		time.Sleep(30 * time.Second)
		os.Exit(0)
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	pc := NewProcessController()
	t.Cleanup(pc.KillAll)

	proc, err := pc.StartProcess(ProcessSpec{
		Name:       "sleep-helper",
		BinaryPath: exe,
		Args:       []string{"-test.run=^TestManagedProcess_HelperSubprocessStartAndKill$"},
		Env:        []string{"GO_CHAOS_SUBPROCESS_HELPER=1"},
	})
	if err != nil {
		t.Fatalf("StartProcess: %v", err)
	}
	if !proc.IsRunning() || proc.PID() <= 0 {
		t.Fatalf("expected running helper process with valid PID")
	}

	if err := proc.Kill(); err != nil {
		t.Fatalf("Kill: %v", err)
	}
	if proc.IsRunning() {
		t.Fatal("expected process not running after Kill")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = proc.WaitExit(ctx)
}

func TestKafkaInspector_GuardChecks(t *testing.T) {
	if _, err := NewKafkaInspector(nil); err == nil {
		t.Fatal("expected empty brokers error")
	}
}
