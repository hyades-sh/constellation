package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/kemalcanbora/constellation/internal/arches"
	"github.com/kemalcanbora/constellation/internal/capacity"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Optional operator-driven hardware sweep reuses the passive reference.
func (p probes) reference(ctx context.Context, deploy, stream, group string, s reading) (*capacity.Reference, error) {
	raw, err := p.kubectl(ctx, nil, "get", "consumers.constellation.io", "-o", "json")
	if err != nil {
		return nil, err
	}
	var list struct{ Items []unstructured.Unstructured }
	if err = json.Unmarshal(raw, &list); err != nil {
		return nil, err
	}
	for i := range list.Items {
		obj := &list.Items[i]
		var spec consumerSpec
		if decodeField(obj.Object["spec"], &spec) != nil || spec.Deployment != deploy || spec.Queue.Stream != stream || spec.Queue.Group != group || spec.Queue.Address != p.redis {
			continue
		}
		report := reportsFor(obj, s, time.Now())[s.Nodes]
		if report.Reference != nil && report.Identity == s.Identity {
			return report.Reference, nil
		}
	}
	return nil, nil
}

func profileNodes(out io.Writer, nodes map[string]capacity.Node, source string, batch int, ref capacity.Reference) (map[string]capacity.Profile, error) {
	src, ok := nodes[source]
	if !ok {
		return nil, fmt.Errorf("missing reference node %s", source)
	}
	result := make(map[string]capacity.Profile)
	for _, name := range slices.Sorted(maps.Keys(nodes)) {
		profile, err := ref.Transfer(src, nodes[name])
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		result[name] = profile
		rates, err := profile.Rates(1)
		if err != nil {
			return nil, err
		}
		fmt.Fprintf(out, "auto-profile node=%s reference=%s batch=%d ping_ms=%.6f cpu_ms=%.6f reference_mhz=%.3f service_ms=%.6f delay_ms=%.6f single_msg_s=%.6f\n", name, source, batch, nodes[name].PingMS, profile.Workers[0].CPUms, ref.MHz, profile.ServiceMS, profile.Workers[0].DelayMS, rates[1])
	}
	return result, nil
}

// Select a profile only for a homogeneous placement. A mixed placement
// requires an explicit order, since the scheduler's next node is unknown.
func install(a *arches.Arches, profiles map[int]map[string]capacity.Profile, nodes string) error {
	unique := slices.Compact(strings.Split(nodes, ","))
	for batch, byNode := range profiles {
		if len(unique) != 1 {
			a.ClearProfile(batch)
			continue
		}
		p, ok := byNode[unique[0]]
		if !ok {
			a.ClearProfile(batch)
			continue
		}
		if err := a.SetProfile(batch, p); err != nil {
			return err
		}
	}
	return nil
}
