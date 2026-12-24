package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"slices"
	"time"
)

const (
	// horizon is how far the forecast looks ahead, in minutes. An application needs one or two to get ready.
	horizon = 5
	// contextMinutes is what the model sees: a bit more than a day.
	contextMinutes = 1536
	// leastMinutes of history are needed for a forecast.
	leastMinutes = 60
	// ratioMinutes is how long past forecasts count for the correction, leastRatios how many it needs.
	ratioMinutes, leastRatios = 1440, 360
	minuteMS                  = 60_000
)

// source is an application in its home cluster.
type source struct{ app, cluster string }

// history is the load of one application in messages per minute.
type history struct {
	minutes []float64 // complete minutes, oldest first
	minute  int64     // the running one, as Unix time in minutes; 0 before the first measurement
	sum     float64   // messages in it so far
	at      int64     // last measurement, Unix milliseconds
	arrived int64     // counter at that time

	asked   int64     // minute of the last forecast
	peak    float64   // forecast then: messages/s in the busiest of the next minutes
	pending []guess   // forecasts whose minutes are not over
	ratios  []float64 // real peak / forecast of past ones
}

type guess struct {
	minute int64
	peak   float64 // messages per minute, before the correction
}

// add takes a measurement of the counter of arrived messages.
func (h *history) add(at, arrived int64) {
	if at <= h.at {
		return
	}
	if h.minute == 0 {
		// The first minute is not complete, so it does not count.
		h.minute, h.at, h.arrived = at/minuteMS+1, at, arrived
		return
	}
	from := h.at
	rate := 0. // messages per ms
	if h.arrived >= 0 && arrived >= h.arrived {
		rate = float64(arrived-h.arrived) / float64(at-from)
	} else if n := len(h.minutes); n > 0 {
		rate = h.minutes[n-1] / minuteMS // the counter began anew: go on as before
	}
	h.at, h.arrived = at, arrived
	for from = max(from, h.minute*minuteMS); from < at; {
		end := min(at, (h.minute+1)*minuteMS)
		h.sum += rate * float64(end-from)
		if from = end; end == (h.minute+1)*minuteMS {
			h.close()
		}
	}
}

// close ends the running minute and compares the forecasts that covered it with what came.
func (h *history) close() {
	h.minutes = append(h.minutes, h.sum)
	h.minutes = h.minutes[max(0, len(h.minutes)-contextMinutes):]
	h.minute, h.sum = h.minute+1, 0
	for len(h.pending) > 0 && h.pending[0].minute+horizon <= h.minute {
		// The forecast was made at the beginning of its minute.
		n := len(h.minutes)
		if g := h.pending[0]; g.peak > 0 && n >= horizon {
			h.ratios = append(h.ratios, slices.Max(h.minutes[n-horizon:])/g.peak)
			h.ratios = h.ratios[max(0, len(h.ratios)-ratioMinutes):]
		}
		h.pending = h.pending[1:]
	}
}

// forecast stores the answer of the model for the minutes that began when the history had this length.
func (h *history) forecast(minute int64, p90 []float64) {
	peak := slices.Max(p90)
	h.pending = append(h.pending, guess{minute, peak})
	h.asked, h.peak = minute, h.correction()*peak/60
}

// correction makes the forecast cover the real peak in 90% of the last day.
func (h *history) correction() float64 {
	if len(h.ratios) < leastRatios {
		return 1
	}
	sorted := slices.Sorted(slices.Values(h.ratios))
	return sorted[min(len(sorted)-1, len(sorted)*9/10)]
}

// expected returns the forecast peak in messages/s, 0 without a recent forecast.
func (h *history) expected() float64 {
	if h.asked == 0 || h.minute-h.asked > 1 {
		return 0
	}
	return h.peak
}

// LoadHistory reads what a hub would know if it had run before: {"until": Unix minute, "apps": [{"cluster", "app",
// "minutes": messages in each minute, "ratios": real peak / forecast of the last day}]}. The last minute is the one
// before until.
func (s *Server) LoadHistory(file string) error {
	raw, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	var saved struct {
		Until int64 `json:"until"`
		Apps  []struct {
			Cluster, App    string
			Minutes, Ratios []float64
		} `json:"apps"`
	}
	if err := json.Unmarshal(raw, &saved); err != nil {
		return fmt.Errorf("%s: %w", file, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range saved.Apps {
		h := &history{minutes: a.Minutes[max(0, len(a.Minutes)-contextMinutes):], minute: saved.Until,
			at: saved.Until * minuteMS, arrived: -1, ratios: a.Ratios[max(0, len(a.Ratios)-ratioMinutes):]}
		s.history[source{a.App, a.Cluster}] = h
		log.Printf("%s: %d minutes of history from %s, forecasts are multiplied by %.2f", a.App, len(h.minutes), a.Cluster, h.correction())
	}
	return nil
}

// Forecast asks the forecaster at this URL after every complete minute, until ctx ends.
func (s *Server) Forecast(ctx context.Context, url string) {
	client, problem := &http.Client{Timeout: 50 * time.Second}, ""
	for ctx.Err() == nil {
		if err := s.forecast(ctx, client, url); err != nil && ctx.Err() == nil {
			if text := err.Error(); text != problem {
				problem = text
				log.Printf("forecaster: %v", err)
			}
		} else if err == nil && problem != "" {
			problem = ""
			log.Printf("forecaster: works again")
		}
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
}

func (s *Server) forecast(ctx context.Context, client *http.Client, url string) error {
	var sources []source
	var minutes []int64
	var question struct {
		Horizon int         `json:"horizon"`
		Series  [][]float64 `json:"series"`
	}
	question.Horizon = horizon
	s.mu.Lock()
	for src, h := range s.history {
		if len(h.minutes) >= leastMinutes && h.minute > h.asked && s.reports[src.cluster].report != nil {
			sources, minutes = append(sources, src), append(minutes, h.minute)
			question.Series = append(question.Series, slices.Clone(h.minutes))
		}
	}
	s.mu.Unlock()
	if len(sources) == 0 {
		return nil
	}
	body, err := json.Marshal(question)
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/forecast", bytes.NewReader(body))
	if err != nil {
		return err
	}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	var answer struct {
		P90   [][]float64 `json:"p90"`
		Error string      `json:"error"`
	}
	if err := json.NewDecoder(response.Body).Decode(&answer); err != nil {
		return err
	}
	if response.StatusCode != http.StatusOK || len(answer.P90) != len(sources) {
		return fmt.Errorf("%s, %d answers for %d applications %s", response.Status, len(answer.P90), len(sources), answer.Error)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, src := range sources {
		if len(answer.P90[i]) != horizon {
			return fmt.Errorf("%s: forecast for %d minutes", src.app, len(answer.P90[i]))
		}
		if h := s.history[src]; h != nil {
			h.forecast(minutes[i], answer.P90[i])
		}
	}
	return nil
}
