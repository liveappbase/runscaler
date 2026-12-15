package health

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealthzPoolFields(t *testing.T) {
	h := newTestServer()
	h.SetCapacityProvider(func() CapacityStatus {
		return CapacityStatus{Limit: 4, InUse: 3, Waiters: 1, DVitestInUse: 2, DVitestOverTime: 1, DVitestOverLimit: 1, DVitestUnclaimed: 1,
			DVitestMarkerUnreadable: 1, DVitestMarkerDirMissing: true, DVitestHoldUntil: "2026-12-14T10:00:20Z"}
	})
	h.RegisterController("gate", &stubController{})
	h.RegisterPool("gate", func() PoolSetStatus {
		return PoolSetStatus{Class: "normal", AdvertisedCapacity: 2, RePolls: 3, RateLimited: 4, ServerErrors: 5, AcquiresAtZero: 6}
	})
	w := httptest.NewRecorder()
	h.handleHealthz(w, httptest.NewRequest("GET", "/healthz", nil))
	body := w.Body.String()
	for _, key := range []string{`"waiters":1`, `"dvitest_in_use":2`, `"dvitest_over_time":1`, `"dvitest_over_limit":1`, `"dvitest_unclaimed":1`, `"dvitest_marker_unreadable":1`, `"dvitest_marker_dir_missing":true`, `"dvitest_hold_until":"2026-12-14T10:00:20Z"`,
		`"advertised_capacity":2`, `"re_polls":3`, `"rate_limited":4`, `"server_errors":5`, `"acquires_at_zero":6`, `"class":"normal"`} {
		if !strings.Contains(body, key) {
			t.Errorf("healthz lacks %s: %s", key, body)
		}
	}
	var resp HealthResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.ScaleSets[0].Pool == nil {
		t.Fatal("per-set pool status missing")
	}
}

func TestHealthzZeroPoolCountsArePresent(t *testing.T) {
	h := newTestServer()
	h.SetCapacityProvider(func() CapacityStatus { return CapacityStatus{Limit: 4} })
	w := httptest.NewRecorder()
	h.handleHealthz(w, httptest.NewRequest("GET", "/healthz", nil))
	if !strings.Contains(w.Body.String(), `"dvitest_in_use":0`) {
		t.Fatalf("a zero dvitest_in_use must read 0, not be absent (the quiet-host check reads it): %s", w.Body.String())
	}
}
