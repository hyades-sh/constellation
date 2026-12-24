package cli

import (
	"fmt"
	"io"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/kemalcanbora/constellation/internal/kube"
	"github.com/kemalcanbora/constellation/internal/measure"
)

// showCluster reads the target cluster (read-only) and prints its nodes and Pending pods.
func showCluster(cmd *cobra.Command, opts *options) error {
	c, err := kube.Connect(opts.kubeconfig, opts.kubeContext)
	if err != nil {
		return err
	}
	snap, err := c.Snapshot(cmd.Context())
	if err != nil {
		return err
	}
	printSnapshot(cmd.OutOrStdout(), snap)
	return nil
}

func printSnapshot(w io.Writer, s measure.Snapshot) {
	fmt.Fprintf(w, "cluster: context %q, %s, Kubernetes %s\n", s.Context, s.Server, s.Version)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "NODE\tARCH\tREADY\tSCHEDULABLE\tCPU FREE/ALLOC\tMEMORY FREE/ALLOC\tGPU FREE/ALLOC\tPODS")
	for _, n := range s.Nodes {
		f := n.Free()
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s/%s\t%s/%s\t%d/%d\t%d/%d\n",
			n.Name, n.Arch, yesNo(n.Ready), schedulable(n),
			cores(f.MilliCPU), cores(n.Allocatable.MilliCPU),
			gib(f.Memory), gib(n.Allocatable.Memory),
			f.GPU, n.Allocatable.GPU, n.Pods, n.MaxPods)
	}
	tw.Flush()
	fmt.Fprintf(w, "pending pods (not scheduled): %d\n", len(s.Pending))
	for _, p := range s.Pending {
		fmt.Fprintf(w, "  %s/%s", p.Namespace, p.Name)
		if p.Reason != "" {
			fmt.Fprintf(w, ": %s: %s", p.Reason, p.Message)
		}
		fmt.Fprintln(w)
	}
	fmt.Fprintln(w)
}

func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

func schedulable(n measure.Node) string {
	if n.Schedulable {
		return "yes"
	}
	if len(n.Taints) > 0 {
		return "no (" + strings.Join(n.Taints, ", ") + ")"
	}
	return "no (cordoned)"
}

func cores(milli int64) string { return fmt.Sprintf("%.1f", float64(milli)/1000) }

func gib(bytes int64) string { return fmt.Sprintf("%.1fGi", float64(bytes)/(1<<30)) }
