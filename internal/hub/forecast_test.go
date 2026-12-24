package hub

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestHistoryPerMinute(t *testing.T) {
	h, at, n := &history{}, int64(1000*minuteMS+20_000), int64(7000)
	h.add(at, n)
	for range 40 { // 100 messages/s, measured every 10 s
		at, n = at+10_000, n+1000
		h.add(at, n)
	}
	if len(h.minutes) != 6 || h.minute != 1007 {
		t.Fatal(h.minutes, h.minute)
	}
	for _, v := range h.minutes {
		if !near(v, 6000) {
			t.Fatal(h.minutes)
		}
	}
	// Nothing was measured for three minutes, the counter went on.
	h.add(at+180_000, n+9000)
	if len(h.minutes) != 9 || !near(h.minutes[7], 3000) {
		t.Fatal(h.minutes)
	}
	// The counter began anew: the load of the last minute is assumed.
	h.add(at+240_000, 5)
	if len(h.minutes) != 10 || !near(h.minutes[9], 3000) {
		t.Fatal(h.minutes)
	}
}

func TestForecastCorrection(t *testing.T) {
	h, at, n := &history{}, int64(0), int64(0)
	h.add(at, n)
	for m := range int64(1000) {
		load := int64(600)
		if m%2 == 0 {
			load = 1200
		}
		at, n = at+minuteMS, n+load
		h.add(at, n)
		h.forecast(h.minute, []float64{100, 600, 100, 100, 100}) // half of what really comes
	}
	if len(h.ratios) < leastRatios || !near(h.correction(), 2) || !near(h.expected(), 20) {
		t.Fatal(len(h.ratios), h.correction(), h.expected())
	}
	h.add(at+3*minuteMS, n)
	if h.expected() != 0 {
		t.Fatal("an old forecast counts")
	}
}

func TestForecastFromSavedHistory(t *testing.T) {
	var asked struct {
		Horizon int
		Series  [][]float64
	}
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&asked); err != nil || r.URL.Path != "/forecast" {
			t.Error(r.URL, err)
		}
		w.Write([]byte(`{"p90": [[60, 120, 72000, 60, 60]]}`))
	}))
	defer service.Close()
	minutes := make([]float64, 2000)
	for i := range minutes {
		minutes[i] = float64(i)
	}
	raw, _ := json.Marshal(map[string]any{"until": 1000, "apps": []any{map[string]any{"cluster": "a", "app": "x", "minutes": minutes}}})
	file := filepath.Join(t.TempDir(), "history.json")
	if err := os.WriteFile(file, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	s := NewServer(time.Minute)
	s.started = time.Time{}
	if err := s.LoadHistory(file); err != nil {
		t.Fatal(err)
	}
	a := home("x", 2000, 800, 0)
	a.Arrived, a.ArrivedMs = 50, 1001*minuteMS+5000
	b := remote("x", 0)
	b.Workers = 0
	if _, err := s.Exchange(context.Background(), cluster("b", nil, b)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Exchange(context.Background(), cluster("a", reachAll, a)); err != nil {
		t.Fatal(err)
	}
	if err := s.forecast(context.Background(), http.DefaultClient, service.URL); err != nil {
		t.Fatal(err)
	}
	got := asked.Series[0]
	if asked.Horizon != horizon || len(got) != contextMinutes || got[len(got)-1] != 1999 || got[len(got)-2] != 1999 {
		t.Fatal(asked.Horizon, len(got), got[len(got)-3:])
	}
	asked.Series = nil
	if err := s.forecast(context.Background(), http.DefaultClient, service.URL); err != nil || asked.Series != nil {
		t.Fatal("asked twice in a minute", err)
	}
	orders, err := s.Exchange(context.Background(), cluster("b", nil, b))
	if err != nil || len(orders.Loads) != 1 || !orders.Loads[0].Prepare || orders.Loads[0].Rate != 0 {
		t.Fatal(orders, err)
	}
	if orders, _ = s.Exchange(context.Background(), cluster("a", reachAll, a)); len(orders.Flows) != 0 || len(orders.Loads) != 0 {
		t.Fatal("work must not leave because of a forecast", orders)
	}
}
