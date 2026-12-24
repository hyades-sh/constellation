package kube

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func podSpec(change func(*corev1.PodSpec)) *corev1.PodSpec {
	s := &corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "shop/orders:1", Env: []corev1.EnvVar{{Name: "REDIS_HOST", Value: "redis"}, {Name: "STREAM", Value: "orders"}}}}}
	change(s)
	return s
}

func TestNotPortable(t *testing.T) {
	yes := true
	secret := &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{}}
	for name, change := range map[string]func(*corev1.PodSpec){
		"secret variable": func(s *corev1.PodSpec) {
			s.Containers[0].Env = append(s.Containers[0].Env, corev1.EnvVar{Name: "KEY", ValueFrom: secret})
		},
		"config map":      func(s *corev1.PodSpec) { s.Containers[0].EnvFrom = make([]corev1.EnvFromSource, 1) },
		"volume":          func(s *corev1.PodSpec) { s.Volumes = []corev1.Volume{{Name: "data"}} },
		"host network":    func(s *corev1.PodSpec) { s.HostNetwork = true },
		"service account": func(s *corev1.PodSpec) { s.ServiceAccountName = "orders" },
		"pull secret":     func(s *corev1.PodSpec) { s.ImagePullSecrets = make([]corev1.LocalObjectReference, 1) },
		"privileged":      func(s *corev1.PodSpec) { s.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: &yes} },
		"init container": func(s *corev1.PodSpec) {
			s.InitContainers = []corev1.Container{{Name: "i", SecurityContext: &corev1.SecurityContext{Privileged: &yes}}}
		},
	} {
		if NotPortable(podSpec(change)) == "" {
			t.Errorf("%s: accepted", name)
		}
	}
	plain := podSpec(func(s *corev1.PodSpec) {
		s.ServiceAccountName = "default"
		s.Volumes = []corev1.Volume{{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
	})
	if why := NotPortable(plain); why != "" {
		t.Error("refused:", why)
	}
}

func TestSetEnvAndRegistry(t *testing.T) {
	s := podSpec(func(*corev1.PodSpec) {})
	SetEnv(s, "REDIS_HOST", "constellation-redis")
	SetEnv(s, "MISSING", "x")
	if v, ok := Env(s, "REDIS_HOST"); !ok || v != "constellation-redis" || len(s.Containers[0].Env) != 2 {
		t.Fatal(s.Containers[0].Env)
	}
	if _, ok := Env(s, "MISSING"); ok {
		t.Fatal("added a variable")
	}
	for image, want := range map[string]string{
		"shop/orders:1":                   "10.0.0.1:5000/shop/orders:1",
		"redis:7":                         "10.0.0.1:5000/redis:7",
		"192.168.1.141:30500/orders:1":    "10.0.0.1:5000/orders:1",
		"ghcr.io/shop/orders@sha256:abcd": "10.0.0.1:5000/shop/orders@sha256:abcd",
		"localhost/orders":                "10.0.0.1:5000/orders",
	} {
		s.Containers[0].Image = image
		if UseRegistry(s, "10.0.0.1:5000"); s.Containers[0].Image != want {
			t.Errorf("%s: %s", image, s.Containers[0].Image)
		}
	}
}
