package kube

import (
	"context"
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// CopyLabel marks what the agent installed for an application of another cluster.
	CopyLabel = "constellation.io/copy"
	// copyVersion is an annotation with the version of the application's template.
	copyVersion = "constellation.io/copy-version"
)

// NotPortable says why pods with this spec cannot be copied to another cluster, "" if they can. What a
// pod needs besides its image does not exist there, and access to the host is never given to a copy.
func NotPortable(spec *corev1.PodSpec) string {
	switch {
	case spec.HostNetwork || spec.HostPID || spec.HostIPC:
		return "it uses the network, processes or IPC of its host"
	case spec.ServiceAccountName != "" && spec.ServiceAccountName != "default":
		return "it uses the service account " + spec.ServiceAccountName
	case len(spec.ImagePullSecrets) > 0:
		return "its image needs a pull secret"
	case spec.NodeName != "":
		return "it is pinned to the node " + spec.NodeName
	case len(spec.ResourceClaims) > 0:
		return "it uses resource claims"
	case len(spec.EphemeralContainers) > 0:
		return "it has ephemeral containers"
	}
	for _, v := range spec.Volumes {
		if v.EmptyDir == nil && v.Secret == nil && v.ConfigMap == nil {
			return "it uses the volume " + v.Name
		}
	}
	if s := spec.SecurityContext; s != nil && len(s.Sysctls) > 0 {
		return "it changes kernel settings"
	}
	for _, c := range slices.Concat(spec.InitContainers, spec.Containers) {
		for _, ef := range c.EnvFrom {
			if ef.SecretRef == nil && ef.ConfigMapRef == nil {
				return "container " + c.Name + " has an unsupported envFrom source"
			}
		}
		for _, p := range c.Ports {
			if p.HostPort != 0 {
				return "container " + c.Name + " uses a port of its host"
			}
		}
		if s := c.SecurityContext; s != nil && (s.Privileged != nil && *s.Privileged || s.Capabilities != nil && len(s.Capabilities.Add) > 0 || s.ProcMount != nil && *s.ProcMount != corev1.DefaultProcMount) {
			return "container " + c.Name + " is privileged"
		}
	}
	return ""
}

// CopyConfigName builds a collision-free name for a copied Secret or ConfigMap in the target cluster.
func CopyConfigName(prefix, name string) string {
	full := prefix + "-" + name
	if len(full) <= 253 {
		return full
	}
	return full[:253]
}

// ReferencedConfigs returns the Secret and ConfigMap names referenced by spec.
// Map values are true when at least one reference is required (not marked optional).
func ReferencedConfigs(spec *corev1.PodSpec) (secrets, configMaps map[string]bool) {
	secrets, configMaps = map[string]bool{}, map[string]bool{}
	mark := func(m map[string]bool, name string, opt *bool) {
		if name == "" {
			return
		}
		req := opt == nil || !*opt
		m[name] = m[name] || req
	}
	for _, v := range spec.Volumes {
		if v.Secret != nil {
			mark(secrets, v.Secret.SecretName, v.Secret.Optional)
		}
		if v.ConfigMap != nil {
			mark(configMaps, v.ConfigMap.Name, v.ConfigMap.Optional)
		}
	}
	for _, c := range slices.Concat(spec.InitContainers, spec.Containers) {
		for _, ef := range c.EnvFrom {
			if ef.SecretRef != nil {
				mark(secrets, ef.SecretRef.Name, ef.SecretRef.Optional)
			}
			if ef.ConfigMapRef != nil {
				mark(configMaps, ef.ConfigMapRef.Name, ef.ConfigMapRef.Optional)
			}
		}
		for _, e := range c.Env {
			if e.ValueFrom == nil {
				continue
			}
			if r := e.ValueFrom.SecretKeyRef; r != nil {
				mark(secrets, r.Name, r.Optional)
			}
			if r := e.ValueFrom.ConfigMapKeyRef; r != nil {
				mark(configMaps, r.Name, r.Optional)
			}
		}
	}
	return secrets, configMaps
}

// RewriteConfigRefs prefixes every Secret and ConfigMap name in spec so copied
// apps cannot collide with each other or with existing cluster objects.
func RewriteConfigRefs(spec *corev1.PodSpec, prefix string) {
	for i := range spec.Volumes {
		v := &spec.Volumes[i]
		if v.Secret != nil && v.Secret.SecretName != "" {
			v.Secret.SecretName = CopyConfigName(prefix, v.Secret.SecretName)
		}
		if v.ConfigMap != nil && v.ConfigMap.Name != "" {
			v.ConfigMap.Name = CopyConfigName(prefix, v.ConfigMap.Name)
		}
	}
	for _, containers := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for i := range containers {
			c := &containers[i]
			for j := range c.EnvFrom {
				if c.EnvFrom[j].SecretRef != nil && c.EnvFrom[j].SecretRef.Name != "" {
					c.EnvFrom[j].SecretRef.Name = CopyConfigName(prefix, c.EnvFrom[j].SecretRef.Name)
				}
				if c.EnvFrom[j].ConfigMapRef != nil && c.EnvFrom[j].ConfigMapRef.Name != "" {
					c.EnvFrom[j].ConfigMapRef.Name = CopyConfigName(prefix, c.EnvFrom[j].ConfigMapRef.Name)
				}
			}
			for j := range c.Env {
				vf := c.Env[j].ValueFrom
				if vf == nil {
					continue
				}
				if vf.SecretKeyRef != nil && vf.SecretKeyRef.Name != "" {
					vf.SecretKeyRef.Name = CopyConfigName(prefix, vf.SecretKeyRef.Name)
				}
				if vf.ConfigMapKeyRef != nil && vf.ConfigMapKeyRef.Name != "" {
					vf.ConfigMapKeyRef.Name = CopyConfigName(prefix, vf.ConfigMapKeyRef.Name)
				}
			}
		}
	}
}

// ConfigMap returns the Data and BinaryData of a ConfigMap, or (nil, nil, nil) if it does not exist.
func (c *Client) ConfigMap(ctx context.Context, ns, name string) (map[string]string, map[string][]byte, error) {
	cm, err := c.cs.CoreV1().ConfigMaps(ns).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	return cm.Data, cm.BinaryData, nil
}

// EnsureSecret creates or updates a copied Secret in ns, labeled as a Constellation copy.
func (c *Client) EnsureSecret(ctx context.Context, ns, name string, data map[string][]byte) error {
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{CopyLabel: "true"}},
		Data:       data,
	}
	_, err := c.cs.CoreV1().Secrets(ns).Create(ctx, s, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		_, err = c.cs.CoreV1().Secrets(ns).Update(ctx, s, metav1.UpdateOptions{})
	}
	return err
}

// EnsureConfigMap creates or updates a copied ConfigMap in ns, labeled as a Constellation copy.
func (c *Client) EnsureConfigMap(ctx context.Context, ns, name string, data map[string]string, binary map[string][]byte) error {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{CopyLabel: "true"}},
		Data:       data,
		BinaryData: binary,
	}
	_, err := c.cs.CoreV1().ConfigMaps(ns).Create(ctx, cm, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		_, err = c.cs.CoreV1().ConfigMaps(ns).Update(ctx, cm, metav1.UpdateOptions{})
	}
	return err
}

// DeleteCopiedConfigs removes all Secrets and ConfigMaps created for remote applications in this namespace.
func (in *Installer) DeleteCopiedConfigs(ctx context.Context) error {
	opts := metav1.ListOptions{LabelSelector: CopyLabel + "=true"}
	if err := in.cs.CoreV1().Secrets(in.Namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, opts); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err := in.cs.CoreV1().ConfigMaps(in.Namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, opts); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

// Env returns the value of a variable that is written in the pod spec itself.
func Env(spec *corev1.PodSpec, name string) (string, bool) {
	for _, c := range spec.Containers {
		for _, e := range c.Env {
			if e.Name == name && e.ValueFrom == nil {
				return e.Value, true
			}
		}
	}
	return "", false
}

// SetEnv changes a variable in all containers that have it.
func SetEnv(spec *corev1.PodSpec, name, value string) {
	for _, containers := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for _, c := range containers {
			for i := range c.Env {
				if c.Env[i].Name == name {
					c.Env[i] = corev1.EnvVar{Name: name, Value: value}
				}
			}
		}
	}
}

// UseRegistry takes the images from another registry, under the same name.
func UseRegistry(spec *corev1.PodSpec, registry string) {
	for _, containers := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for i := range containers {
			containers[i].Image = InRegistry(containers[i].Image, registry)
		}
	}
}

// InRegistry is the name of an image in another registry.
func InRegistry(image, registry string) string {
	if first, rest, ok := strings.Cut(image, "/"); ok && (strings.ContainsAny(first, ".:") || first == "localhost") {
		image = rest
	}
	return registry + "/" + image
}

// PodSpec reads the pod spec of a Deployment.
func (c *Client) PodSpec(ctx context.Context, ns, deployment string) (*corev1.PodSpec, error) {
	d, err := c.cs.AppsV1().Deployments(ns).Get(ctx, deployment, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return &d.Spec.Template.Spec, nil
}

// Fit is WorkerFit for pods that do not exist here yet.
func (c *Client) Fit(ctx context.Context, spec *corev1.PodSpec) (WorkerFit, error) {
	nodes, pods, err := c.nodesAndPods(ctx)
	if err != nil {
		return WorkerFit{}, err
	}
	return workerFit(spec, nodes, pods), nil
}

// Copy is an installed application of another cluster.
type Copy struct {
	Version         string
	Replicas, Ready int
}

// Copy returns nil if the Deployment does not exist. One that the agent did not install is an error.
func (c *Client) Copy(ctx context.Context, ns, name string) (*Copy, error) {
	d, err := c.cs.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if d.Labels[CopyLabel] == "" {
		return nil, fmt.Errorf("the Deployment %s was not installed by Constellation", name)
	}
	return &Copy{d.Annotations[copyVersion], int(*d.Spec.Replicas), int(d.Status.ReadyReplicas)}, nil
}

// Install creates the Deployment with one worker, or changes its pod spec to a new version.
func (c *Client) Install(ctx context.Context, ns, name, version string, spec corev1.PodSpec) error {
	labels := map[string]string{"app": name, CopyLabel: "true"}
	one := int32(1)
	d := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels, Annotations: map[string]string{copyVersion: version}},
		Spec: appsv1.DeploymentSpec{Replicas: &one, Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: spec}},
	}
	api := c.cs.AppsV1().Deployments(ns)
	_, err := api.Create(ctx, d, metav1.CreateOptions{})
	if !apierrors.IsAlreadyExists(err) {
		return err
	}
	old, err := api.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	old.Annotations[copyVersion], old.Spec.Template.Spec = version, spec
	_, err = api.Update(ctx, old, metav1.UpdateOptions{})
	return err
}

// WhyNotReady names what keeps the pods of a Deployment from running, as far as Kubernetes tells.
func (c *Client) WhyNotReady(ctx context.Context, ns, deployment string) string {
	_, pods, err := c.workers(ctx, ns, deployment)
	if err != nil {
		return err.Error()
	}
	for _, p := range pods {
		for _, s := range slices.Concat(p.Status.InitContainerStatuses, p.Status.ContainerStatuses) {
			if w := s.State.Waiting; w != nil && w.Reason != "ContainerCreating" && w.Reason != "PodInitializing" {
				return strings.TrimSpace(w.Reason + " " + w.Message)
			}
		}
		if p.Spec.NodeName == "" {
			return "no node was found for the pod"
		}
	}
	return "the pod is not ready"
}
