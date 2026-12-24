package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/kemalcanbora/constellation/internal/capacity"
	"github.com/kemalcanbora/constellation/internal/nodecollector"
	core "k8s.io/api/core/v1"
)

type probes struct {
	opts                  *options
	ns, image, dir, redis string
	active                bool
}

func (p probes) kubectl(ctx context.Context, in io.Reader, args ...string) ([]byte, error) {
	a := []string{"-n", p.ns}
	if p.opts.kubeContext != "" {
		a = append(a, "--context", p.opts.kubeContext)
	}
	if p.opts.kubeconfig != "" {
		a = append(a, "--kubeconfig", p.opts.kubeconfig)
	}
	cmd := exec.CommandContext(ctx, "kubectl", append(a, args...)...)
	cmd.Stdin = in
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("kubectl %s: %w %s", args[0], err, stderr.String())
	}
	return out, nil
}

const pingScript = `
import sys,redis,time,statistics
host,port=sys.argv[1].rsplit(':',1)
r=redis.Redis(host=host.strip('[]'),port=int(port),socket_timeout=3)
r.ping()
v=[]
for i in range(100):
 t=time.monotonic_ns()
 r.ping()
 v.append((time.monotonic_ns()-t)/1e6)
 time.sleep(.01)
print(statistics.median(v))
`

type sweepSample struct {
	WorkMS, WaitMS, Pass int
	Policy, Governor     string
	BusyPct              float64
	MHz                  nodecollector.Stats
}

func curve(report nodecollector.Report, raw []byte) ([]capacity.Point, error) {
	var points []capacity.Point
	if len(raw) == 0 {
		// A passive reading is a snapshot, never a guessed maximum.
		busy := report.Busy["cpu"]
		if busy == nil || busy.Count == 0 {
			return nil, fmt.Errorf("missing CPU utilization")
		}
		for _, pol := range report.Policies {
			if pol.Frequency.Count > 0 {
				points = append(points, capacity.Point{BusyPct: busy.Mean, MHz: pol.Frequency.Mean})
			}
		}
	} else {
		pairs := map[[2]int][]sweepSample{}
		dec := json.NewDecoder(bytes.NewReader(raw))
		for {
			var s sweepSample
			if err := dec.Decode(&s); err == io.EOF {
				break
			} else if err != nil {
				return nil, err
			}
			pol := report.Policies[s.Policy]
			if pol == nil || pol.Governor != s.Governor || s.MHz.Count == 0 || pol.Frequency.Count == 0 {
				return nil, fmt.Errorf("missing or changed CPU policy %s", s.Policy)
			}
			k := [2]int{s.WorkMS, s.WaitMS}
			pairs[k] = append(pairs[k], s)
		}
		for _, pair := range pairs {
			if len(pair) != 2 || pair[0].Pass != 1 || pair[1].Pass != 2 {
				return nil, fmt.Errorf("incomplete CPU sweep")
			}
			points = append(points, capacity.Point{BusyPct: (pair[0].BusyPct + pair[1].BusyPct) / 2, MHz: (pair[0].MHz.Mean + pair[1].MHz.Mean) / 2})
		}
	}
	return capacity.FitCurve(points)
}

func (p probes) measure(ctx context.Context, node core.Node) (result capacity.Node, err error) {
	ctx, cancel := context.WithTimeout(ctx, 6*time.Minute)
	defer cancel()
	name := fmt.Sprintf("capacity-probe-%016x", rand.Uint64())
	spec := map[string]any{"spec": map[string]any{"automountServiceAccountToken": false, "terminationGracePeriodSeconds": 1, "activeDeadlineSeconds": 360, "nodeSelector": map[string]string{"kubernetes.io/hostname": node.Labels[core.LabelHostname]}}}
	overrides, _ := json.Marshal(spec)
	if _, err = p.kubectl(ctx, nil, "run", name, "--image="+p.image, "--restart=Never", "--overrides="+string(overrides), "--command", "--", "sleep", "360"); err != nil {
		return
	}
	defer func() {
		clean, done := context.WithTimeout(context.Background(), time.Minute)
		defer done()
		if _, e := p.kubectl(clean, nil, "delete", "pod", name, "--ignore-not-found", "--wait=false"); e != nil {
			err = fmt.Errorf("clean up %s: %w", name, e)
		}
	}()
	if _, err = p.kubectl(ctx, nil, "wait", "--for=condition=Ready", "pod/"+name, "--timeout=75s"); err != nil {
		return
	}
	actual, e := p.kubectl(ctx, nil, "get", "pod", name, "-o", "jsonpath={.spec.nodeName}")
	if e != nil || string(actual) != node.Name {
		return result, fmt.Errorf("unexpected probe placement %q: %v", actual, e)
	}
	tool := func(binary string, command string) ([]byte, error) {
		path := filepath.Join(p.dir, node.Status.NodeInfo.Architecture, binary)
		f, e := os.Open(path)
		if e != nil {
			return nil, e
		}
		defer f.Close()
		return p.kubectl(ctx, f, "exec", "-i", name, "--", "sh", "-ec", "cat >/tmp/tool; chmod +x /tmp/tool; exec /tmp/tool "+command)
	}
	data, e := tool("node-collector", "-rounds 1")
	if e != nil {
		return result, e
	}
	var report nodecollector.Report
	if err = json.Unmarshal(data, &report); err != nil {
		return
	}
	var raw []byte
	if p.active {
		raw, err = tool("node-characterize", `-cpu "$(python -c 'import os; print(min(os.sched_getaffinity(0)))')"`)
		if err != nil {
			return
		}
	}
	result.Curve, err = curve(report, raw)
	if err != nil {
		return
	}
	ping, e := p.kubectl(ctx, nil, "exec", name, "--", "python", "-c", pingScript, p.redis)
	if e != nil {
		return result, e
	}
	err = json.Unmarshal(ping, &result.PingMS)
	return
}

func (p probes) discover(ctx context.Context) (map[string]capacity.Node, error) {
	data, err := p.kubectl(ctx, nil, "get", "nodes", "-o", "json")
	if err != nil {
		return nil, err
	}
	var nodes core.NodeList
	if err = json.Unmarshal(data, &nodes); err != nil {
		return nil, err
	}
	out := map[string]capacity.Node{}
	var mu sync.Mutex
	var failures []string
	var wg sync.WaitGroup
	for _, n := range nodes.Items {
		ready := false
		for _, c := range n.Status.Conditions {
			if c.Type == core.NodeReady && c.Status == core.ConditionTrue {
				ready = true
			}
		}
		if !ready || n.Spec.Unschedulable || n.Status.NodeInfo.OperatingSystem != "linux" || n.Labels[core.LabelHostname] == "" {
			continue
		}
		wg.Go(func() {
			v, e := p.measure(ctx, n)
			mu.Lock()
			defer mu.Unlock()
			if e != nil {
				failures = append(failures, n.Name+": "+e.Error())
				return
			}
			out[n.Name] = v
		})
	}
	wg.Wait()
	if len(failures) > 0 {
		return nil, fmt.Errorf("node profiling failed: %s", strings.Join(failures, "; "))
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no eligible nodes")
	}
	return out, nil
}
