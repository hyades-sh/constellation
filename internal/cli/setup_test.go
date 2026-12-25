package cli

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/kemalcanbora/constellation/internal/hub"
	hubpb "github.com/kemalcanbora/constellation/internal/hub/hubpb"
)

func testCA(t *testing.T) credential {
	t.Helper()
	ca, err := newCA()
	if err != nil {
		t.Fatal(err)
	}
	return ca
}

// testWire is what a pod with this certificate gets.
func testWire(t *testing.T, ca credential, role, cluster string) *wire {
	t.Helper()
	own, err := ca.issue(role, cluster)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for name, raw := range map[string][]byte{"ca.crt": ca.Cert, "tls.crt": own.Cert, "tls.key": own.Key} {
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("TLS_DIR", dir)
	w, err := newWire()
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestOnlyMembersReachTheHub(t *testing.T) {
	ca := testCA(t)
	server := grpc.NewServer(append(testWire(t, ca, hubRole, "hub").server(), allowPings, grpc.UnaryInterceptor(ownReports))...)
	hubpb.RegisterHubServer(server, hub.NewServer(time.Second))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve(listener)
	defer server.Stop()

	used := 0
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		used++
		there, err := net.Dial("tcp", r.RequestURI)
		if err != nil || r.Method != http.MethodConnect {
			http.Error(w, "no", http.StatusBadGateway)
			return
		}
		here, _, _ := w.(http.Hijacker).Hijack()
		here.Write([]byte("HTTP/1.1 200 OK\r\n\r\n"))
		go func() { there.(*net.TCPConn).ReadFrom(here) }()
		here.(*net.TCPConn).ReadFrom(there)
	}))
	defer proxy.Close()

	ask := func(w *wire, name, role string) error {
		conn, err := w.dial(listener.Addr().String(), role)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err = hubpb.NewHubClient(conn).Exchange(ctx, &hubpb.Report{Cluster: name})
		return err
	}
	member := testWire(t, ca, agentRole, "edge")
	// The hub has just started: this answer comes from the hub itself.
	joined := func(err error) bool { return strings.Contains(status.Convert(err).Message(), "collects reports") }
	if err := ask(member, "edge", hubRole); !joined(err) {
		t.Fatal(err)
	}
	member.proxy = strings.TrimPrefix(proxy.URL, "http://")
	if err := ask(member, "edge", hubRole); !joined(err) || used == 0 {
		t.Fatal(err, used)
	}
	member.proxy = ""
	if err := ask(member, "other", hubRole); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("a report in the name of another cluster: %v", err)
	}
	if err := ask(member, "edge", agentRole); err == nil || joined(err) {
		t.Fatalf("the hub passed as an agent: %v", err)
	}
	for what, w := range map[string]*wire{"plain": {}, "another authority": testWire(t, testCA(t), agentRole, "edge"), "no agent": testWire(t, ca, hubRole, "edge")} {
		if err := ask(w, "edge", hubRole); err == nil || joined(err) || status.Code(err) == codes.PermissionDenied {
			t.Fatalf("%s: %v", what, err)
		}
	}
	server2 := testWire(t, ca, agentRole, "edge")
	server2.roots = testWire(t, testCA(t), agentRole, "x").roots
	if err := ask(server2, "edge", hubRole); err == nil || joined(err) {
		t.Fatalf("a hub of another authority was trusted: %v", err)
	}
}

// strict converts an object to its type and refuses fields that Kubernetes does not know.
func strict(t *testing.T, o *unstructured.Unstructured, into any) {
	t.Helper()
	if err := runtime.DefaultUnstructuredConverter.FromUnstructuredWithValidation(o.Object, into, true); err != nil {
		t.Fatalf("%s %s: %v", o.GetKind(), o.GetName(), err)
	}
}

func TestSetupObjects(t *testing.T) {
	ca := testCA(t)
	s := &setup{options: &options{}, namespace: "ns", image: "constellation-agent:v1", registry: "lab:5000"}
	c := connection{Headscale: "https://hs", Key: "k", CA: ca.Cert, Own: ca, host: "h"}
	hubSide, err := s.hubObjects(c, "constellation-forecaster:v1")
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(file, []byte(joinToken{"edge", "100.64.0.1:7444", c}.String()+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	token, err := readToken(file)
	if err != nil {
		t.Fatal(err)
	}
	agentSide, err := s.agentObjects(token, true)
	if err != nil {
		t.Fatal(err)
	}
	programs := map[string]*corev1.PodSpec{}
	for _, o := range slices.Concat(hubSide, agentSide) {
		switch o.GetKind() {
		case "Deployment":
			d := &appsv1.Deployment{}
			strict(t, o, d)
			programs[d.Name] = &d.Spec.Template.Spec
		case "DaemonSet":
			d := &appsv1.DaemonSet{}
			strict(t, o, d)
			programs[d.Name] = &d.Spec.Template.Spec
		case "Secret":
			strict(t, o, &corev1.Secret{})
		case "Role":
			strict(t, o, &rbacv1.Role{})
		case "RoleBinding":
			strict(t, o, &rbacv1.RoleBinding{})
		case "ClusterRoleBinding":
			strict(t, o, &rbacv1.ClusterRoleBinding{})
		}
	}
	for name, pod := range programs {
		for _, c := range pod.Containers {
			if !strings.HasPrefix(c.Image, "lab:5000/") || strings.HasSuffix(c.Image, ":dev") {
				t.Errorf("%s: image %s", name, c.Image)
			}
		}
	}
	for _, app := range []string{hubName, agentName} {
		pod := programs[app]
		if len(pod.Containers) != 2 || pod.Containers[1].Name != "network" || pod.ServiceAccountName != app || pod.AutomountServiceAccountToken != nil {
			t.Errorf("%s: %+v", app, pod)
		}
	}
	if args := programs[hubName].Containers[0].Args; args[len(args)-1] != "--forecaster=http://constellation-forecaster:8080" {
		t.Error(args)
	}
	env := map[string]string{}
	for _, e := range programs[agentName].Containers[0].Env {
		if _, twice := env[e.Name]; twice {
			t.Errorf("%s is set twice", e.Name)
		}
		env[e.Name] = e.Value
	}
	if env["HUB"] != "100.64.0.1:7444" || env["CLUSTER"] != "edge" || env["INSTALL_APPS"] != "true" || env["TLS_DIR"] == "" {
		t.Error(env)
	}
}

func TestNetworkIP(t *testing.T) {
	for in, want := range map[string]string{`["fd7a::1","100.64.0.3"]`: "100.64.0.3", `["fd7a::1"]`: "", "": "", "x": ""} {
		if got := networkIP(map[string][]byte{"device_ips": []byte(in)}); got != want {
			t.Errorf("%q: %q", in, got)
		}
	}
}

func TestUseRedisPVC(t *testing.T) {
	ca := testCA(t)
	s := &setup{options: &options{}, namespace: "ns", image: "constellation-agent:v1"}
	c := connection{Headscale: "https://hs", Key: "k", CA: ca.Cert, Own: ca, host: "h"}
	objs, err := s.agentObjects(joinToken{"edge", "100.64.0.1:7444", c}, false)
	if err != nil {
		t.Fatal(err)
	}
	objs = useRedisPVC(objs, "local-path", "2Gi")
	var pvc corev1.PersistentVolumeClaim
	strict(t, objs[0], &pvc)
	if pvc.Name != redisPVCName || pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "local-path" {
		t.Fatalf("unexpected PVC: %+v", pvc)
	}
	if got := pvc.Spec.Resources.Requests.Storage().String(); got != "2Gi" {
		t.Fatalf("storage = %s, want 2Gi", got)
	}
	var redisDeploy appsv1.Deployment
	strict(t, find(objs, "Deployment", "constellation-redis"), &redisDeploy)
	vols := redisDeploy.Spec.Template.Spec.Volumes
	if len(vols) != 1 || vols[0].PersistentVolumeClaim == nil || vols[0].PersistentVolumeClaim.ClaimName != redisPVCName || vols[0].EmptyDir != nil {
		t.Fatalf("unexpected redis volumes: %+v", vols)
	}
}
