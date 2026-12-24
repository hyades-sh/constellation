package cli

import (
	"strings"
	"testing"

	"github.com/kemalcanbora/constellation/internal/hub"
)

func TestPrintStatus(t *testing.T) {
	st := hub.Status{
		Clusters: []hub.ClusterStatus{
			{Name: "home", Seconds: 3, TakesWork: true, Nodes: 2, CPU: [2]float64{3.5, 16}, Memory: [2]float64{1 << 30, 4 << 30}, RoundTrip: map[string]float64{"lab": 74.2}},
			{Name: "lab", Seconds: 90, Silent: true}},
		Apps: []hub.AppStatus{{App: "shop/orders", Home: "home", Incoming: 1200, Unplaced: 50, Expected: 1500, Places: []hub.PlaceStatus{
			{Cluster: "home", Workers: 2, Done: 900, Capacity: 950, Waiting: 7}, {Cluster: "lab", Workers: 1, Ready: true, Problem: "did not start"}}}},
	}
	var clusters, apps strings.Builder
	printClusters(&clusters, st)
	printApps(&apps, st)
	for _, want := range []string{"3.5 of 16.0", "1.0Gi of 4.0Gi", "lab 74 ms", "(silent)"} {
		if !strings.Contains(clusters.String(), want) {
			t.Errorf("no %q in\n%s", want, &clusters)
		}
	}
	for _, want := range []string{"1200 messages/s arrive in home", "950/s", "lab is kept ready, up to 1500", "lab: did not start", "no cluster can take 50"} {
		if !strings.Contains(apps.String(), want) {
			t.Errorf("no %q in\n%s", want, &apps)
		}
	}
	t.Logf("\n%s\n%s", &clusters, &apps)
}
