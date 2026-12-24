package capacity

import "fmt"

// DurationSample measures warmed worker time, excluding queue and transport.
type DurationSample struct {
	AudioSeconds float64 `json:"audio_seconds"`
	ElapsedMS    float64 `json:"elapsed_ms"`
}

// DurationModel is specific to a device, decoding settings and speech distribution.
type DurationModel struct {
	FixedMS     float64 `json:"fixed_ms"`
	MSPerSecond float64 `json:"ms_per_second"`
	MeanMS      float64 `json:"mean_ms"`
	MinSeconds  float64 `json:"min_seconds"`
	MaxSeconds  float64 `json:"max_seconds"`
}

func FitDuration(samples []DurationSample) (DurationModel, error) {
	var m DurationModel
	if len(samples) < 2 {
		return m, fmt.Errorf("need at least two durations")
	}
	m.MinSeconds = samples[0].AudioSeconds
	var x, y float64
	for _, s := range samples {
		if !positive(s.AudioSeconds) || !positive(s.ElapsedMS) {
			return m, fmt.Errorf("invalid duration sample")
		}
		x += s.AudioSeconds
		y += s.ElapsedMS
		m.MinSeconds = min(m.MinSeconds, s.AudioSeconds)
		m.MaxSeconds = max(m.MaxSeconds, s.AudioSeconds)
	}
	x /= float64(len(samples))
	m.MeanMS = y / float64(len(samples))
	var xx, xy float64
	for _, s := range samples {
		dx := s.AudioSeconds - x
		xx += dx * dx
		xy += dx * (s.ElapsedMS - m.MeanMS)
	}
	if !positive(xx) || m.MinSeconds == m.MaxSeconds {
		return m, fmt.Errorf("no duration variation")
	}
	m.MSPerSecond = xy / xx
	m.FixedMS = m.MeanMS - m.MSPerSecond*x
	if !positive(m.FixedMS) || !positive(m.MSPerSecond) {
		return m, fmt.Errorf("nonphysical duration fit")
	}
	return m, nil
}

func (m DurationModel) PredictMS(seconds float64) (float64, error) {
	v := m.FixedMS + m.MSPerSecond*seconds
	if !positive(seconds) || !positive(v) || !positive(m.FixedMS) || !positive(m.MSPerSecond) {
		return 0, fmt.Errorf("invalid clip or fit")
	}
	return v, nil
}
