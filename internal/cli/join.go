package cli

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func newJoinCommand(opts *options) *cobra.Command {
	s := &setup{options: opts}
	var file, storageClass, storageSize, gpuRuntimeClass string
	var installApps, dryRun bool
	cmd := &cobra.Command{
		Use:   "join",
		Short: "Connect this cluster to a hub",
		Long: "Connect this cluster to a hub: install the agent, its connection to the other clusters and a small Redis for their " +
			"work. The agent looks after the Consumers in its own namespace.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			t, err := readToken(file)
			if err != nil {
				return err
			}
			if dryRun {
				printPlan(cmd.OutOrStdout(), "join",
					fmt.Sprintf("use the namespace %s in the cluster of %s as %q", s.namespace, opts.target(), t.Cluster),
					"install the agent and the Constellation Redis",
					fmt.Sprintf("connect the agent to %s and to the hub at %s", t.Headscale, t.Hub))
				return showCluster(cmd, opts)
			}
			in, err := s.connect()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), setupTime)
			defer cancel()
			objects, err := s.agentObjects(t, installApps)
			if err != nil {
				return err
			}
			if gpuRuntimeClass != "" {
				setProfilerRuntimeClass(objects, gpuRuntimeClass)
			}
			sc := storageClass
			if sc == "" {
				sc, err = in.DefaultStorageClass(ctx)
				if err != nil {
					fmt.Fprintf(cmd.ErrOrStderr(), "warning: cannot check StorageClasses (%v); constellation-redis uses emptyDir\n", err)
				}
			}
			if sc != "" {
				objects = useRedisPVC(objects, sc, storageSize)
			} else {
				fmt.Fprintln(cmd.OutOrStdout(), "note: no default StorageClass, constellation-redis uses emptyDir")
			}
			if err := in.Apply(ctx, object("Namespace", s.namespace)); err != nil {
				return err
			}
			if err := in.Apply(ctx, objects...); err != nil {
				return err
			}
			fmt.Fprintln(cmd.OutOrStdout(), "installed, waiting for the agent")
			for _, name := range []string{"constellation-redis", agentName} {
				if err := in.Rolled(ctx, name); err != nil {
					return err
				}
			}
			ip, err := waitIP(ctx, in, agentName)
			if err != nil {
				return err
			}
			if err := in.WaitLog(ctx, agentName, hubConnected); err != nil {
				return fmt.Errorf("the agent does not reach the hub: %w", err)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "%s joined, it is at %s in the network between the clusters\n", t.Cluster, ip)
			return nil
		},
	}
	s.flags(cmd, true)
	cmd.Flags().StringVar(&file, "token-file", "", "file written by constellation token (required)")
	cmd.Flags().BoolVar(&installApps, "install-apps", false, "let the agent start applications of the other clusters here")
	cmd.Flags().StringVar(&storageClass, "storage-class", "", "StorageClass for constellation-redis PVC (default: cluster default, or emptyDir if none)")
	cmd.Flags().StringVar(&storageSize, "storage-size", "1Gi", "size of the constellation-redis PersistentVolumeClaim")
	cmd.Flags().StringVar(&gpuRuntimeClass, "gpu-runtime-class", "", "optional RuntimeClassName (e.g. nvidia) for constellation-profiler so nvidia-smi works on desktop/server GPU nodes")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "only print what would be done")
	_ = cmd.MarkFlagRequired("token-file")
	return cmd
}

// agentFiles are the manifests of a member cluster.
var agentFiles = []string{"consumer-crd.yaml", "cluster-role.yaml", "network-role.yaml", "auto-role.yaml", "receiver.yaml", "agent.yaml"}

func (s *setup) agentObjects(t joinToken, installApps bool) ([]*unstructured.Unstructured, error) {
	files := agentFiles
	env := map[string]string{"HUB": t.Hub, "CLUSTER": t.Cluster, "NETWORK_SECRET": agentName + "-network", "RECEIVE_REDIS": "constellation-redis:6379", "RECEIVE_RABBITMQ": "true",
		"LEAVING": "false"} // it may be left over from a leave that did not finish
	if installApps {
		files = append([]string{"install-role.yaml"}, files...)
		env["INSTALL_APPS"], env["IMAGE_REGISTRY"] = "true", s.registry
	}
	objects, err := manifest(files, "APP", agentName)
	if err != nil {
		return nil, err
	}
	t.host = "constellation-" + t.Cluster
	if err := t.add(find(objects, "Deployment", agentName), agentName, env); err != nil {
		return nil, err
	}
	objects = append(append(t.secrets(agentName), s.nodeBinding()), objects...)
	return objects, s.images(objects)
}

// nodeBinding lets the agent see where a worker fits.
func (s *setup) nodeBinding() *unstructured.Unstructured {
	o := object("ClusterRoleBinding", "constellation-agent-nodes-"+s.namespace)
	o.SetAPIVersion("rbac.authorization.k8s.io/v1")
	o.Object["roleRef"] = map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "constellation-agent-nodes"}
	o.Object["subjects"] = []any{map[string]any{"kind": "ServiceAccount", "name": agentName, "namespace": s.namespace}}
	return o
}

const redisPVCName = "constellation-redis-data"

// useRedisPVC attaches a PersistentVolumeClaim to constellation-redis so queued
// work from other clusters survives pod restarts.
func useRedisPVC(objects []*unstructured.Unstructured, storageClass, size string) []*unstructured.Unstructured {
	if size == "" {
		size = "1Gi"
	}
	pvcSpec := map[string]any{
		"accessModes": []any{"ReadWriteOnce"},
		"resources": map[string]any{
			"requests": map[string]any{"storage": size},
		},
	}
	if storageClass != "" {
		pvcSpec["storageClassName"] = storageClass
	}
	pvc := object("PersistentVolumeClaim", redisPVCName)
	pvc.Object["spec"] = pvcSpec

	if d := find(objects, "Deployment", "constellation-redis"); d != nil {
		_ = unstructured.SetNestedSlice(d.Object, []any{
			map[string]any{
				"name":                  "data",
				"persistentVolumeClaim": map[string]any{"claimName": redisPVCName},
			},
		}, "spec", "template", "spec", "volumes")
	}
	return append([]*unstructured.Unstructured{pvc}, objects...)
}

// setProfilerRuntimeClass configures spec.template.spec.runtimeClassName on the
// constellation-profiler DaemonSet (needed for nvidia-smi on desktop/datacenter GPU nodes
// where the NVIDIA runtime is not the cluster default).
func setProfilerRuntimeClass(objects []*unstructured.Unstructured, runtimeClass string) {
	if ds := find(objects, "DaemonSet", "constellation-profiler"); ds != nil && runtimeClass != "" {
		_ = unstructured.SetNestedField(ds.Object, runtimeClass, "spec", "template", "spec", "runtimeClassName")
	}
}
