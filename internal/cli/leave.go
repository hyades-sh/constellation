package cli

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/kemalcanbora/constellation/internal/kube"
)

func newLeaveCommand(opts *options) *cobra.Command {
	s := &setup{options: opts}
	var hub, force, dryRun bool
	var wait time.Duration
	cmd := &cobra.Command{
		Use:   "leave",
		Short: "Disconnect this cluster and remove what init and join installed",
		Long: "Disconnect this cluster and remove what init and join installed. Work of other clusters that is already here is " +
			"done first. The namespace, your applications and their Consumers stay.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if dryRun {
				steps := []string{fmt.Sprintf("use the namespace %s in the cluster of %s", s.namespace, opts.target()),
					"take no more work from other clusters and finish what is here",
					"remove their applications, the agent, its connection and the Constellation Redis"}
				if hub {
					steps = append(steps, "remove the hub, the forecaster and the certificate authority")
				}
				printPlan(cmd.OutOrStdout(), "leave", steps...)
				return nil
			}
			in, err := s.connect()
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if !force {
				ctx, cancel := context.WithTimeout(cmd.Context(), wait)
				defer cancel()
				if err := finish(ctx, in); err != nil {
					return fmt.Errorf("%w\nnothing was removed; --force removes everything, also unfinished work of other clusters", err)
				}
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), setupTime)
			defer cancel()
			if err := s.remove(ctx, in, hub); err != nil {
				return err
			}
			fmt.Fprintln(out, "left; the namespace, your applications and Consumers are still there")
			return nil
		},
	}
	s.flags(cmd, false)
	cmd.Flags().BoolVar(&hub, "hub", false, "also remove the hub; the other clusters then work alone")
	cmd.Flags().BoolVar(&force, "force", false, "do not wait until the work of other clusters is done")
	cmd.Flags().DurationVar(&wait, "wait", 10*time.Minute, "how long to wait for that")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "only print what would be done")
	return cmd
}

// finish tells the agent to take no more work and waits until the applications of other clusters are idle.
func finish(ctx context.Context, in *kube.Installer) error {
	_, running, err := in.Copies(ctx)
	if err != nil || len(running) == 0 {
		return err
	}
	if err := in.SetEnv(ctx, agentName, "LEAVING", "true"); err != nil {
		return err
	}
	for {
		if _, running, err = in.Copies(ctx); err == nil && len(running) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("still working: %s", strings.Join(running, ", "))
		case <-time.After(3 * time.Second):
		}
	}
}

func (s *setup) remove(ctx context.Context, in *kube.Installer, hub bool) error {
	copies, _, err := in.Copies(ctx)
	if err != nil {
		return err
	}
	for _, name := range copies {
		consumer, deployment := object("Consumer", name), object("Deployment", name)
		consumer.SetAPIVersion("constellation.io/v1alpha1")
		deployment.SetAPIVersion("apps/v1")
		if err := in.Delete(ctx, consumer, deployment); err != nil {
			return err
		}
	}
	if err := in.DeleteCopiedConfigs(ctx); err != nil {
		return err
	}
	remove := func(app string, files ...string) error {
		objects, err := manifest(files, "APP", app)
		if err != nil {
			return err
		}
		return in.Delete(ctx, append(objects, object("Secret", app+"-tls"), object("Secret", app+"-network"))...)
	}
	if err := remove(agentName, "agent.yaml", "receiver.yaml", "auto-role.yaml", "install-role.yaml", "network-role.yaml"); err != nil {
		return err
	}
	if err := in.Delete(ctx, object("PersistentVolumeClaim", redisPVCName)); err != nil {
		return err
	}
	if err := in.Delete(ctx, s.nodeBinding()); err != nil {
		return err
	}
	if hub {
		if err := remove(hubName, "hub.yaml", "forecaster.yaml", "network-role.yaml"); err != nil {
			return err
		}
		if err := in.Delete(ctx, object("Secret", caSecret)); err != nil {
			return err
		}
	}
	// These two serve the whole cluster, perhaps also an agent in another namespace.
	consumer := object("Consumer", "")
	consumer.SetAPIVersion("constellation.io/v1alpha1")
	noConsumers, noBinding, err := in.Unused(ctx, "constellation-agent-nodes", consumer)
	if err != nil {
		return err
	}
	if !noBinding {
		return nil
	}
	shared := []string{"cluster-role.yaml"}
	if noConsumers {
		shared = append(shared, "consumer-crd.yaml")
	}
	objects, err := manifest(shared)
	if err != nil {
		return err
	}
	return in.Delete(ctx, objects...)
}
