package arches

import "math"

// Load contexts (contexts.py).
const (
	ContextStable   = "stable"
	ContextChanging = "changing"
	ContextQueue    = "queue"
)

var contexts = []string{ContextStable, ContextChanging, ContextQueue}

// contextClassifier: queue when the backlog is above queueBacklog messages; otherwise stable when the
// coefficient of variation of the incoming rate over the last minute is below stableCV, else changing.
type contextClassifier struct {
	stableCV, queueBacklog float64
	recent                 []float64
	size                   int
}

func newContextClassifier(stepSeconds, stableCV, queueBacklog float64) *contextClassifier {
	return &contextClassifier{stableCV: stableCV, queueBacklog: queueBacklog,
		size: max(2, int(math.Round(60/stepSeconds)))}
}

// update adds the incoming rate of this step and returns its context.
func (c *contextClassifier) update(incoming, backlog float64) string {
	c.recent = append(c.recent, incoming)
	if len(c.recent) > c.size {
		c.recent = c.recent[1:]
	}
	if backlog > c.queueBacklog {
		return ContextQueue
	}
	cv := 0.0
	if len(c.recent) > 1 {
		mean := 0.0
		for _, v := range c.recent {
			mean += v
		}
		mean /= float64(len(c.recent))
		ss := 0.0
		for _, v := range c.recent {
			ss += (v - mean) * (v - mean)
		}
		cv = math.Sqrt(ss/float64(len(c.recent))) / max(mean, 1.0) // population std, as numpy
	}
	if cv < c.stableCV {
		return ContextStable
	}
	return ContextChanging
}
