package capacity

import "fmt"

// Forecast is the predicted throughput of one placement and the history behind it.
type Forecast struct {
	Rate   float64
	Source string
	// Fallback: this kind of layout (local, remote, mixed) was never measured, so the waits come
	// from another kind. Good enough to compare nodes, not to size the number of workers.
	Fallback bool
}

// Forecast predicts the throughput of one placement from history alone, capped by the Redis CPU
// budget. nodes has one entry per worker, so a node repeats when it runs several. An error means
// the capacity is unknown, not zero.
func (c Components) Forecast(nodes []string, redis string, quota float64) (Forecast, error) {
	if len(nodes) == 0 || redis == "" || !positive(quota) {
		return Forecast{}, fmt.Errorf("no placement or Redis CPU budget")
	}
	p, used, err := c.Compose(nodes, redis)
	if err != nil {
		return Forecast{}, err
	}
	rate, err := p.Rate(nodes)
	if err != nil {
		return Forecast{}, err
	}
	want := layout(nodes, redis)
	f := Forecast{Rate: min(rate, 1000*quota/p.ServiceMS), Source: want + " history", Fallback: used != want}
	if f.Fallback {
		f.Source = fmt.Sprintf("fallback: %s history for a %s placement", used, want)
	}
	if !positive(c.ByLayout[want].Mean) {
		f.Source += ", pooled CPU cost"
	}
	return f, nil
}
