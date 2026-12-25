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
	for name, change := range map[string]func(*corev1.PodSpec){
		"empty envFrom":   func(s *corev1.PodSpec) { s.Containers[0].EnvFrom = make([]corev1.EnvFromSource, 1) },
		"hostPath volume": func(s *corev1.PodSpec) { s.Volumes = []corev1.Volume{{Name: "data"}} },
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
	portable := podSpec(func(s *corev1.PodSpec) {
		s.ServiceAccountName = "default"
		s.Volumes = []corev1.Volume{
			{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			{Name: "sec", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "api-key"}}},
			{Name: "cfg", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app-cfg"}}}},
		}
		s.Containers[0].EnvFrom = []corev1.EnvFromSource{
			{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "env-sec"}}},
			{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "env-cfg"}}},
		}
		s.Containers[0].Env = append(s.Containers[0].Env,
			corev1.EnvVar{Name: "TOKEN", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "key-sec"}, Key: "tok"}}},
			corev1.EnvVar{Name: "MODE", ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "key-cfg"}, Key: "mode"}}},
		)
	})
	if why := NotPortable(portable); why != "" {
		t.Error("refused:", why)
	}
}

func TestReferencedAndRewriteConfigs(t *testing.T) {
	yes := true
	s := podSpec(func(s *corev1.PodSpec) {
		s.Volumes = []corev1.Volume{
			{Name: "sec", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "vol-sec"}}},
			{Name: "cfg", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "vol-cfg"}, Optional: &yes}}},
		}
		s.Containers[0].EnvFrom = []corev1.EnvFromSource{
			{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "env-sec"}}},
		}
		s.Containers[0].Env = append(s.Containers[0].Env,
			corev1.EnvVar{Name: "MODE", ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "key-cfg"}, Key: "mode"}}},
		)
	})
	secs, cms := ReferencedConfigs(s)
	if !secs["vol-sec"] || !secs["env-sec"] || len(secs) != 2 {
		t.Fatalf("unexpected secrets: %+v", secs)
	}
	if cms["vol-cfg"] || !cms["key-cfg"] || len(cms) != 2 {
		t.Fatalf("unexpected configMaps: %+v", cms)
	}
	RewriteConfigRefs(s, "remote-app-abc")
	if s.Volumes[0].Secret.SecretName != "remote-app-abc-vol-sec" ||
		s.Volumes[1].ConfigMap.Name != "remote-app-abc-vol-cfg" ||
		s.Containers[0].EnvFrom[0].SecretRef.Name != "remote-app-abc-env-sec" ||
		s.Containers[0].Env[2].ValueFrom.ConfigMapKeyRef.Name != "remote-app-abc-key-cfg" {
		t.Fatalf("rewrite failed: %+v", s)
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
