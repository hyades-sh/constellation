package cli

import (
	"context"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/kemalcanbora/constellation/internal/kube"
)

const (
	// startLimit is how long new workers may take to become ready before the scale-up is undone.
	startLimit = 2 * time.Minute
	// retryAfter is how long no worker is added after that.
	retryAfter = 5 * time.Minute
)

// scaler applies the recommendation of one Consumer in Auto mode.
type scaler struct {
	cluster        *kube.Client
	ns, deployment string
	min            int
	nodes          []string // where workers should run, one entry each
	added          int      // replica count of the last scale-up, 0 when it is settled
	at             time.Time
	noAddsUntil    time.Time
	last           string // what was done last, for the status
}

// place binds waiting workers that leave the choice of the node to the agent.
func (a *scaler) place(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	nodes, err := a.cluster.PlaceWorkers(ctx, a.ns, a.deployment, a.nodes)
	if len(nodes) > 0 {
		log.Printf("%s: placed workers on %s", a.deployment, strings.Join(nodes, ","))
	}
	return err
}

// apply brings a stable Deployment from its current count to n. It reports whether it scaled.
func (a *scaler) apply(ctx context.Context, current, n int, source string, p *workerPlan, fit kube.WorkerFit) (bool, error) {
	a.added = 0
	n = a.allowed(time.Now(), current, n, fit)
	if n == current {
		return false, nil
	}
	a.nodes = nil
	if p != nil {
		a.nodes = slices.Clone(p.Nodes)
	}
	var keep []string
	if n < current && len(a.nodes) == n {
		keep = a.nodes
	}
	return true, a.scale(ctx, current, n, keep, source)
}

// allowed limits additions to the workers that have room, and to none while a failed scale-up is
// recent.
func (a *scaler) allowed(now time.Time, current, n int, fit kube.WorkerFit) int {
	if n <= current {
		return n
	}
	if now.Before(a.noAddsUntil) {
		return current
	}
	if len(fit.Hosts) > 0 {
		room := 0
		for _, h := range fit.Hosts {
			room += h.Room
		}
		n = min(n, current+room)
	}
	return n
}

// undo removes workers that did not become ready in time. Without it one worker that cannot start
// would stop all measurements and decisions.
func (a *scaler) undo(ctx context.Context, ready, desired int) error {
	if a.added != desired || ready >= desired || ready < a.min || time.Since(a.at) < startLimit {
		return nil
	}
	a.noAddsUntil = time.Now().Add(retryAfter)
	a.nodes = nil
	return a.scale(ctx, desired, ready, nil, "workers did not become ready")
}

func (a *scaler) scale(ctx context.Context, from, to int, keep []string, why string) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := a.cluster.Scale(ctx, a.ns, a.deployment, to, keep); err != nil {
		return err
	}
	a.added = 0
	if to > from {
		a.added = to
	}
	a.at = time.Now()
	a.last = fmt.Sprintf("%s %d -> %d (%s) %s", a.at.UTC().Format(time.RFC3339), from, to, why, strings.Join(a.nodes, ","))
	log.Printf("%s: %s", a.deployment, a.last)
	return nil
}
