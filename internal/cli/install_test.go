package cli

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/kemalcanbora/constellation/internal/kube"
)

func TestCopyName(t *testing.T) {
	long := copyName("a-very-long-namespace-name/" + strings.Repeat("x", 200))
	for _, name := range []string{long, copyName("shop/orders.v2")} {
		if !clusterName.MatchString(name) || len(name) > 57 { // Kubernetes adds up to 6 for the pods' hash
			t.Error(name)
		}
	}
	if copyName("a-b/c") == copyName("a/b-c") {
		t.Error("two applications, one name")
	}
}

func TestAdapt(t *testing.T) {
	var app appTemplate
	app.Remote.Env.Host, app.Remote.Env.Port, app.Remote.Env.Stream = "REDIS_HOST", "REDIS_PORT", "STREAM"
	app.Pod = corev1.PodSpec{ServiceAccountName: "default", PriorityClassName: "high", Containers: []corev1.Container{{Image: "home:5000/orders:1",
		Env: []corev1.EnvVar{
			{Name: "REDIS_HOST", Value: "redis"},
			{Name: "REDIS_PORT", Value: "6380"},
			{Name: "STREAM", Value: "orders"},
			{Name: "LOG", Value: "info"},
			{Name: "API_KEY", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "creds"}, Key: "key"}}},
		}}}}
	in := installer{queue: "constellation-redis:6379", registry: "lab:5000"}
	pod := in.adapt("remote-shop-orders-abc", app, "constellation:shop/orders")
	for name, want := range map[string]string{"REDIS_HOST": "constellation-redis", "REDIS_PORT": "6379", "STREAM": "constellation:shop/orders", "LOG": "info"} {
		if v, _ := kube.Env(&pod, name); v != want {
			t.Errorf("%s=%s", name, v)
		}
	}
	if pod.Containers[0].Env[4].ValueFrom.SecretKeyRef.Name != "remote-shop-orders-abc-creds" {
		t.Errorf("secret ref not rewritten: %+v", pod.Containers[0].Env[4])
	}
	if app.Pod.Containers[0].Env[4].ValueFrom.SecretKeyRef.Name != "creds" {
		t.Error("mutated original template secret ref")
	}
	if pod.Containers[0].Image != "lab:5000/orders:1" || pod.SchedulerName != kube.SchedulerName || pod.PriorityClassName != "" || *pod.AutomountServiceAccountToken {
		t.Errorf("%+v", pod)
	}
	if v, _ := kube.Env(&app.Pod, "STREAM"); v != "orders" {
		t.Error("changed the template")
	}
}
