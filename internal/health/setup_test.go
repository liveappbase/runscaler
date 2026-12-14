package health

// Pins a set whose setup step (its registration) is being retried: /readyz
// answers 503 and /healthz is degraded and names the set, the step and the
// last error, also while another set is ready. Cleared, both are as before.
// (Opus r2 P2-2)

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestASetupRetryIsNotReady(t *testing.T) {
	h := newTestServer()
	h.RegisterController("ready-set", &stubController{})
	h.MarkConnected("ready-set")
	h.MarkSetupFailing("gate", "register the scale set", "503 Service Unavailable")

	w := httptest.NewRecorder()
	h.handleReadyz(w, httptest.NewRequest("GET", "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz %d while a set's setup is retried, want 503", w.Code)
	}
	w = httptest.NewRecorder()
	h.handleHealthz(w, httptest.NewRequest("GET", "/healthz", nil))
	var resp HealthResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	want := SetupFailure{ScaleSet: "gate", Step: "register the scale set", LastError: "503 Service Unavailable"}
	if resp.Status != "degraded" || len(resp.SetupFailures) != 1 || resp.SetupFailures[0] != want {
		t.Fatalf("healthz %s %+v, want degraded naming %+v", resp.Status, resp.SetupFailures, want)
	}

	h.ClearSetupFailing("gate")
	w = httptest.NewRecorder()
	h.handleReadyz(w, httptest.NewRequest("GET", "/readyz", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("control: cleared, readyz %d", w.Code)
	}
}
