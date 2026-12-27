package cli

import (
	"testing"
	"time"
)

func TestDemoStatus(t *testing.T) {
	now := time.Now()
	st := demoStatus(now, now.Add(-time.Minute))
	if len(st.Clusters) != 3 || len(st.Apps) != 3 || len(st.Timeline) < 10 {
		t.Fatalf("unexpected demo status: clusters=%d apps=%d timeline=%d", len(st.Clusters), len(st.Apps), len(st.Timeline))
	}
	for _, c := range st.Clusters {
		if len(c.NodeList) == 0 {
			t.Errorf("cluster %s has empty nodeList", c.Name)
		}
	}
}
