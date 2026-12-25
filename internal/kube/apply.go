package kube

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/restmapper"
)

// Objects reads the objects of a YAML file.
func Objects(raw []byte) ([]*unstructured.Unstructured, error) {
	var out []*unstructured.Unstructured
	d := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 4096)
	for {
		o := &unstructured.Unstructured{}
		if err := d.Decode(&o.Object); errors.Is(err, io.EOF) {
			return out, nil
		} else if err != nil {
			return nil, err
		}
		if len(o.Object) > 0 {
			out = append(out, o)
		}
	}
}

// Installer creates and deletes objects of any kind.
type Installer struct {
	*Client
	Namespace string // for objects that belong to one
	dynamic   dynamic.Interface
	mapper    *restmapper.DeferredDiscoveryRESTMapper
}

// Installer works in one namespace of this cluster. Only for a client from Connect.
func (c *Client) Installer(ns string) (*Installer, error) {
	d, err := dynamic.NewForConfig(c.cfg)
	if err != nil {
		return nil, err
	}
	return &Installer{c, ns, d, restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(c.cs.Discovery()))}, nil
}

func (in *Installer) resource(o *unstructured.Unstructured) (dynamic.ResourceInterface, error) {
	gvk := o.GroupVersionKind()
	m, err := in.mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil {
		return nil, err
	}
	if m.Scope.Name() == meta.RESTScopeNameNamespace {
		return in.dynamic.Resource(m.Resource).Namespace(in.Namespace), nil
	}
	return in.dynamic.Resource(m.Resource), nil
}

// Apply creates the objects or changes them to this. Other fields of existing objects stay.
func (in *Installer) Apply(ctx context.Context, objects ...*unstructured.Unstructured) error {
	for _, o := range objects {
		r, err := in.resource(o)
		if err == nil {
			_, err = r.Apply(ctx, o.GetName(), o, metav1.ApplyOptions{FieldManager: "constellation", Force: true})
		}
		if err != nil {
			return fmt.Errorf("%s %s: %w", o.GetKind(), o.GetName(), err)
		}
	}
	return nil
}

// Delete removes the objects; what does not exist is fine.
func (in *Installer) Delete(ctx context.Context, objects ...*unstructured.Unstructured) error {
	background := metav1.DeletePropagationBackground
	for _, o := range objects {
		r, err := in.resource(o)
		if err == nil {
			err = r.Delete(ctx, o.GetName(), metav1.DeleteOptions{PropagationPolicy: &background})
		}
		if err != nil && !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
			return fmt.Errorf("%s %s: %w", o.GetKind(), o.GetName(), err)
		}
	}
	return nil
}

// DefaultStorageClass returns the name of the cluster's default StorageClass, or "" if none is marked default.
func (c *Client) DefaultStorageClass(ctx context.Context) (string, error) {
	list, err := c.cs.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", err
	}
	for _, sc := range list.Items {
		if sc.Annotations["storageclass.kubernetes.io/is-default-class"] == "true" ||
			sc.Annotations["storageclass.beta.kubernetes.io/is-default-class"] == "true" {
			return sc.Name, nil
		}
	}
	return "", nil
}

// Secret returns the data of a Secret, nil if it does not exist.
func (c *Client) Secret(ctx context.Context, ns, name string) (map[string][]byte, error) {
	s, err := c.cs.CoreV1().Secrets(ns).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return s.Data, nil
}

// Copies counts the installed applications of other clusters and those that still have workers.
func (in *Installer) Copies(ctx context.Context) (all, running []string, err error) {
	list, err := in.cs.AppsV1().Deployments(in.Namespace).List(ctx, metav1.ListOptions{LabelSelector: CopyLabel + "=true"})
	if err != nil {
		return nil, nil, err
	}
	for _, d := range list.Items {
		all = append(all, d.Name)
		if d.Spec.Replicas == nil || *d.Spec.Replicas > 0 {
			running = append(running, d.Name)
		}
	}
	return all, running, nil
}

// SetEnv changes a variable of the first container of a Deployment.
func (in *Installer) SetEnv(ctx context.Context, deployment, name, value string) error {
	api := in.cs.AppsV1().Deployments(in.Namespace)
	d, err := api.Get(ctx, deployment, metav1.GetOptions{})
	if err != nil {
		return err
	}
	c := &d.Spec.Template.Spec.Containers[0]
	c.Env = slices.DeleteFunc(c.Env, func(e corev1.EnvVar) bool { return e.Name == name })
	c.Env = append(c.Env, corev1.EnvVar{Name: name, Value: value})
	_, err = api.Update(ctx, d, metav1.UpdateOptions{})
	return err
}

// Rolled waits until the Deployment runs in its newest version.
func (in *Installer) Rolled(ctx context.Context, name string) error {
	for {
		d, err := in.cs.AppsV1().Deployments(in.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil && ctx.Err() == nil {
			return err
		}
		if err == nil && d.Status.ObservedGeneration >= d.Generation && d.Status.UpdatedReplicas == *d.Spec.Replicas &&
			d.Status.Replicas == d.Status.UpdatedReplicas && d.Status.AvailableReplicas == *d.Spec.Replicas {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s did not start: %s", name, in.why(name))
		case <-time.After(time.Second):
		}
	}
}

// why collects what Kubernetes and the containers say about a Deployment that does not work.
func (in *Installer) why(name string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	text := in.WhyNotReady(ctx, in.Namespace, name)
	for _, c := range in.logs(ctx, name, 5) {
		text += "\n" + c
	}
	return text
}

// logs returns the last lines of each container of a Deployment, with the container's name in front.
func (in *Installer) logs(ctx context.Context, name string, lines int64) (out []string) {
	pods, err := in.cs.CoreV1().Pods(in.Namespace).List(ctx, metav1.ListOptions{LabelSelector: "app=" + name})
	if err != nil {
		return nil
	}
	for _, p := range pods.Items {
		for _, c := range p.Spec.Containers {
			raw, err := in.cs.CoreV1().Pods(in.Namespace).GetLogs(p.Name, &corev1.PodLogOptions{Container: c.Name, TailLines: &lines}).DoRaw(ctx)
			if err != nil {
				continue
			}
			for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
				out = append(out, c.Name+": "+line)
			}
		}
	}
	return out
}

// WaitLog waits until a container of the Deployment logs this text.
func (in *Installer) WaitLog(ctx context.Context, name, text string) error {
	for {
		for _, line := range in.logs(ctx, name, 200) {
			if strings.Contains(line, text) {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return errors.New(in.why(name))
		case <-time.After(2 * time.Second):
		}
	}
}

// Unused reports whether no Consumer and no binding to a cluster role is left, so that the parts for the whole
// cluster can go.
func (in *Installer) Unused(ctx context.Context, clusterRole string, consumers *unstructured.Unstructured) (noConsumers, noBinding bool, err error) {
	bindings, err := in.cs.RbacV1().ClusterRoleBindings().List(ctx, metav1.ListOptions{})
	if err != nil {
		return false, false, err
	}
	noBinding = true
	for _, b := range bindings.Items {
		noBinding = noBinding && b.RoleRef.Name != clusterRole
	}
	gvk := consumers.GroupVersionKind()
	m, err := in.mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if meta.IsNoMatchError(err) {
		return true, noBinding, nil
	}
	if err != nil {
		return false, false, err
	}
	list, err := in.dynamic.Resource(m.Resource).List(ctx, metav1.ListOptions{Limit: 1})
	if err != nil {
		return false, false, err
	}
	return len(list.Items) == 0, noBinding, nil
}

// AskService sends a GET request to a Service through the API server, so nothing has to be open to the outside.
func (in *Installer) AskService(ctx context.Context, service, port, path string) ([]byte, error) {
	return in.cs.CoreV1().Services(in.Namespace).ProxyGet("http", service, port, path, nil).DoRaw(ctx)
}
