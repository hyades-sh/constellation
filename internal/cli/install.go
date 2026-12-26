package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	hubpb "github.com/kemalcanbora/constellation/internal/hub/hubpb"
	"github.com/kemalcanbora/constellation/internal/kube"
	"github.com/kemalcanbora/constellation/internal/transfer"
)

const (
	// idleLimit is how long an installed application keeps its workers without work.
	idleLimit = 10 * time.Minute
	// leavingLimit is the same for a cluster that leaves. By then all others have orders without it.
	leavingLimit = 40 * time.Second
)

// remoteSpec is spec.remote of a Consumer: with it, other clusters may install the application.
type remoteSpec struct {
	MaxReplicas int `json:"maxReplicas"` // in each of the other clusters
	Env         struct {
		Host   string `json:"host"` // names of the variables that hold the address of the queue
		Port   string `json:"port"`
		Stream string `json:"stream"`
	} `json:"env"`
}

// appTemplate is what the agent of another cluster needs to install an application.
type copiedConfigMap struct {
	Data       map[string]string `json:"data,omitempty"`
	BinaryData map[string][]byte `json:"binaryData,omitempty"`
}

// appTemplate is what travels inside hubpb.Template.Spec (encrypted end-to-end via mTLS).
type appTemplate struct {
	Pod        corev1.PodSpec               `json:"pod"`
	Remote     remoteSpec                   `json:"remote"`
	Metrics    string                       `json:"metrics"`
	Batch      int                          `json:"batch"`
	SLO        string                       `json:"slo"`
	Group      string                       `json:"group"`
	Secrets    map[string]map[string][]byte `json:"secrets,omitempty"`
	ConfigMaps map[string]copiedConfigMap   `json:"configMaps,omitempty"`
}

// template describes an application of this cluster for the others; nil if it stays here.
func (a agent) template(ctx context.Context, obj *unstructured.Unstructured) *hubpb.Template {
	var spec consumerSpec
	if decodeField(obj.Object["spec"], &spec) != nil || spec.Remote == nil || spec.foreign() {
		return nil
	}
	out := &hubpb.Template{App: spec.app(obj)}
	pod, err := a.cluster.PodSpec(ctx, obj.GetNamespace(), spec.Deployment)
	if err != nil {
		out.Problem = err.Error()
		return out
	}
	env := spec.Remote.Env
	if out.Problem = kube.NotPortable(pod); out.Problem == "" && spec.ExclusiveGPU {
		out.Problem = "it needs a GPU of its own"
	}
	for _, name := range []string{env.Host, env.Port, env.Stream} {
		if _, ok := kube.Env(pod, name); !ok && name != "" && out.Problem == "" {
			out.Problem = "spec.remote.env names " + name + ", but no container sets it"
		}
	}
	if v, _ := kube.Env(pod, env.Stream); v != spec.Queue.Stream && out.Problem == "" {
		out.Problem = fmt.Sprintf("%s is %q, but the queue is %q", env.Stream, v, spec.Queue.Stream)
	}
	if out.Problem == "" {
		tpl := appTemplate{Pod: *pod, Remote: *spec.Remote, Metrics: spec.Metrics, Batch: spec.BatchSize, SLO: spec.SLO, Group: spec.Queue.Group}
		secRefs, cmRefs := kube.ReferencedConfigs(pod)
		if len(secRefs) > 0 {
			tpl.Secrets = map[string]map[string][]byte{}
			for secName, required := range secRefs {
				data, err := a.cluster.Secret(ctx, obj.GetNamespace(), secName)
				if err != nil {
					out.Problem = fmt.Sprintf("read Secret %s: %v", secName, err)
					break
				}
				if data == nil {
					if required {
						out.Problem = fmt.Sprintf("Secret %s not found", secName)
						break
					}
					continue
				}
				tpl.Secrets[secName] = data
			}
		}
		if out.Problem == "" && len(cmRefs) > 0 {
			tpl.ConfigMaps = map[string]copiedConfigMap{}
			for cmName, required := range cmRefs {
				data, bin, err := a.cluster.ConfigMap(ctx, obj.GetNamespace(), cmName)
				if err != nil {
					out.Problem = fmt.Sprintf("read ConfigMap %s: %v", cmName, err)
					break
				}
				if data == nil && bin == nil {
					if required {
						out.Problem = fmt.Sprintf("ConfigMap %s not found", cmName)
						break
					}
					continue
				}
				tpl.ConfigMaps[cmName] = copiedConfigMap{Data: data, BinaryData: bin}
			}
		}
		if out.Problem == "" {
			out.Spec, err = json.Marshal(tpl)
			if err != nil {
				out.Problem = err.Error()
			}
		}
	}
	return out
}

// installer runs applications of other clusters in this one, in the agent's namespace.
type installer struct {
	a          agent
	ns         string
	queue      string // host:port of the Redis for work from other clusters
	redis      *redis.Client
	registry   string // where this cluster gets images; "" as in the home cluster
	idle       time.Duration
	startLimit time.Duration
	copies     map[string]*installed
	searched   bool // for copies from before the agent started
}

func (in *installer) limit() time.Duration {
	if in.startLimit > 0 {
		return in.startLimit
	}
	return defaultStartLimit
}

type installed struct {
	offer   *hubpb.Template // nil: found here after a start, its home cluster has not reported yet
	group   string          // of its workers; only without an offer
	needed  time.Time       // when there was work last
	started time.Time       // when a worker was asked for and none is ready yet
	retry   time.Time       // not before, after a failure
	why     string          // of that failure
	fit     kube.WorkerFit
	fitAt   time.Time
}

// copyName is a valid and unique object name for an application.
func copyName(app string) string {
	sum := sha256.Sum256([]byte(app))
	name := strings.NewReplacer("/", "-", ".", "-").Replace(app)
	return "remote-" + strings.TrimRight(name[:min(len(name), 40)], "-") + "-" + hex.EncodeToString(sum[:3])
}

// round looks after all applications that other clusters offer, or offered since the agent started.
func (in *installer) round(ctx context.Context, templates []*hubpb.Template) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	in.search(ctx)
	for _, t := range templates {
		if in.copies[t.App] == nil {
			in.copies[t.App] = &installed{needed: time.Now()}
		}
		in.copies[t.App].offer = t
	}
	for name, st := range in.copies {
		t := st.offer
		if t == nil {
			if err := in.watchOrphan(ctx, name, st); err != nil {
				log.Printf("%s: %v", name, err)
			}
			continue
		}
		app, err := in.tend(ctx, st)
		if err != nil {
			app = &hubpb.App{Problem: err.Error()} // the hub logs it
		}
		if app != nil {
			app.App, app.Remote = t.App, true
			in.a.hub.notRunning(copyName(t.App), app)
		}
	}
}

// search finds the applications that an earlier agent installed, once. Their home cluster may be gone for good.
func (in *installer) search(ctx context.Context) {
	if in.searched {
		return
	}
	list, err := in.a.consumers.List(ctx, meta.ListOptions{LabelSelector: kube.CopyLabel + "=true"})
	if err != nil {
		log.Printf("search installed applications: %v", err)
		return
	}
	in.searched = true
	for _, c := range list.Items {
		stream, _, _ := unstructured.NestedString(c.Object, "spec", "queue", "stream")
		group, _, _ := unstructured.NestedString(c.Object, "spec", "queue", "group")
		if app, ok := strings.CutPrefix(stream, transfer.StreamPrefix); ok && in.copies[app] == nil {
			in.copies[app] = &installed{group: group, needed: time.Now()}
		}
	}
}

// watchOrphan stops an application whose home cluster does not report, when nothing is left to do for it.
func (in *installer) watchOrphan(ctx context.Context, app string, st *installed) error {
	name := copyName(app)
	have, err := in.a.cluster.Copy(ctx, in.ns, name)
	if err != nil || have == nil || have.Replicas == 0 {
		return err
	}
	unread, pending, err := transfer.Left(ctx, in.redis, transfer.StreamFor(app), st.group)
	if err != nil {
		return err
	}
	if unread+pending > 0 {
		st.needed = time.Now()
	}
	if time.Since(st.needed) <= in.idle {
		return nil
	}
	log.Printf("%s: its home cluster is away and there is no work for %s, stopped", app, in.idle)
	return in.stop(ctx, name)
}

// tend installs, starts or stops one application if needed. It returns what to report to the hub while
// no worker is measured, nil if nothing.
func (in *installer) tend(ctx context.Context, st *installed) (*hubpb.App, error) {
	t := st.offer
	name, stream, now := copyName(t.App), transfer.StreamFor(t.App), time.Now()
	have, err := in.a.cluster.Copy(ctx, in.ns, name)
	if err != nil {
		return nil, err
	}
	group, err := in.a.streams.group(stream)
	if err != nil {
		return nil, nil // the agent is starting
	}
	if have == nil && group != "" {
		return nil, nil // the owner of this cluster installed it
	}
	var spec appTemplate
	if err := json.Unmarshal(t.Spec, &spec); err != nil {
		return nil, err
	}
	// The other side is not trusted to have checked this.
	if why := kube.NotPortable(&spec.Pod); why != "" {
		return nil, fmt.Errorf("%s", why)
	}
	pod := in.adapt(name, spec, stream)
	sum := sha256.Sum256(append([]byte(in.queue+in.registry), t.Spec...))
	version := hex.EncodeToString(sum[:8])

	waiting := int64(0)
	if have != nil {
		unread, pending, err := transfer.Left(ctx, in.redis, stream, spec.Group)
		if err != nil {
			return nil, err
		}
		waiting = unread + pending
	}
	wanted := in.a.hub.load(t.App, true) > 0 || in.a.hub.prepare(t.App) || waiting > 0
	if wanted {
		st.needed = now
	}
	if have != nil && have.Ready > 0 {
		st.started = time.Time{}
	}
	switch {
	case have == nil && wanted && now.After(st.retry):
		if err := in.ensureConfigs(ctx, name, spec); err != nil {
			return nil, err
		}
		if err := in.a.cluster.Install(ctx, in.ns, name, version, pod); err != nil {
			return nil, err
		}
		if err := in.consumer(ctx, name, stream, spec); err != nil {
			return nil, err
		}
		have, st.started = &kube.Copy{Version: version, Replicas: 1}, now
		log.Printf("%s: installed as %s", t.App, name)
	case have == nil:
	case have.Version != version:
		if err := in.ensureConfigs(ctx, name, spec); err != nil {
			return nil, err
		}
		if err := in.a.cluster.Install(ctx, in.ns, name, version, pod); err != nil {
			return nil, err
		}
		log.Printf("%s: %s has a new version", t.App, name)
	case group == "":
		if err := in.consumer(ctx, name, stream, spec); err != nil {
			return nil, err
		}
	case have.Replicas == 0 && wanted && now.After(st.retry):
		if err := in.a.cluster.Scale(ctx, in.ns, name, 1, nil); err != nil {
			return nil, err
		}
		have.Replicas, st.started = 1, now
		log.Printf("%s: started again", t.App)
	case have.Replicas > 0 && have.Ready == 0:
		if st.started.IsZero() {
			st.started = now
		}
		if now.Sub(st.started) > in.limit() {
			st.why, st.retry, st.started = in.a.cluster.WhyNotReady(ctx, in.ns, name), now.Add(retryAfter), time.Time{}
			if err := in.stop(ctx, name); err != nil {
				return nil, err
			}
			have.Replicas = 0
			log.Printf("%s: did not start: %s", t.App, st.why)
		}
	case have.Replicas > 0 && now.Sub(st.needed) > in.idle:
		if err := in.stop(ctx, name); err != nil {
			return nil, err
		}
		have.Replicas = 0
		log.Printf("%s: no work for %s, stopped", t.App, in.idle)
	}

	app := &hubpb.App{Batch: int32(spec.Batch)}
	if now.Before(st.retry) {
		app.Problem = "did not start: " + st.why
		return app, nil
	}
	if now.Sub(st.fitAt) >= fitEvery {
		if st.fit, err = in.a.cluster.Fit(ctx, &pod); err != nil {
			return nil, err
		}
		st.fitAt = now
	}
	if len(st.fit.Unverified) > 0 {
		return nil, fmt.Errorf("cannot place pods with %s", strings.Join(st.fit.Unverified, ", "))
	}
	for _, h := range st.fit.Hosts {
		app.Fits += int32(h.Room)
	}
	if have != nil {
		app.Fits += int32(have.Replicas) // those have their place already
	}
	app.MayAdd, app.Share = int32(min(spec.Remote.MaxReplicas, in.a.bundle.MaxPods)), st.fit.Share
	return app, nil
}

func (in *installer) stop(ctx context.Context, name string) error {
	in.a.hub.forgetApp(name)
	return in.a.cluster.Scale(ctx, in.ns, name, 0, nil)
}

func (in *installer) ensureConfigs(ctx context.Context, prefix string, t appTemplate) error {
	for secName, data := range t.Secrets {
		if err := in.a.cluster.EnsureSecret(ctx, in.ns, kube.CopyConfigName(prefix, secName), data); err != nil {
			return fmt.Errorf("copy Secret %s: %w", secName, err)
		}
	}
	for cmName, cm := range t.ConfigMaps {
		if err := in.a.cluster.EnsureConfigMap(ctx, in.ns, kube.CopyConfigName(prefix, cmName), cm.Data, cm.BinaryData); err != nil {
			return fmt.Errorf("copy ConfigMap %s: %w", cmName, err)
		}
	}
	return nil
}

// adapt lets the pods read the queue of this cluster and leaves the choice of the node to the agent.
func (in *installer) adapt(prefix string, t appTemplate, stream string) corev1.PodSpec {
	pod := *t.Pod.DeepCopy()
	host, port, _ := net.SplitHostPort(in.queue)
	kube.SetEnv(&pod, t.Remote.Env.Host, host)
	kube.SetEnv(&pod, t.Remote.Env.Port, port)
	kube.SetEnv(&pod, t.Remote.Env.Stream, stream)
	kube.RewriteConfigRefs(&pod, prefix)
	if in.registry != "" {
		kube.UseRegistry(&pod, in.registry)
	}
	no := false
	pod.ServiceAccountName, pod.DeprecatedServiceAccount, pod.AutomountServiceAccountToken = "", "", &no
	pod.PriorityClassName, pod.Priority, pod.PreemptionPolicy = "", nil, nil
	pod.SchedulerName = kube.SchedulerName
	return pod
}

// consumer creates the Consumer of an installed application. ARCHES chooses its number of workers.
func (in *installer) consumer(ctx context.Context, name, stream string, t appTemplate) error {
	host, _, _ := net.SplitHostPort(in.queue)
	redisName, _, _ := strings.Cut(host, ".")
	spec := map[string]any{
		"mode": "Auto", "deployment": name, "metrics": t.Metrics, "slo": t.SLO, "maxReplicas": int64(t.Remote.MaxReplicas),
		"queue": map[string]any{"type": "redis", "address": in.queue, "dedicatedDeployment": redisName, "stream": stream, "group": t.Group},
	}
	if t.Batch > 0 {
		spec["batchSize"] = int64(t.Batch)
	}
	_, err := in.a.consumers.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "constellation.io/v1alpha1", "kind": "Consumer",
		"metadata": map[string]any{"name": name, "labels": map[string]any{kube.CopyLabel: "true"}}, "spec": spec,
	}}, meta.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}
