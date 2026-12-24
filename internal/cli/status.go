package cli

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/kemalcanbora/constellation/internal/hub"
)

func newClustersCommand(opts *options) *cobra.Command {
	return statusCommand(opts, "clusters", "List the connected clusters, their free space and the round trips (run it for the hub's cluster)", printClusters)
}

func newAppsCommand(opts *options) *cobra.Command {
	return statusCommand(opts, "apps", "List the applications and where their work is done (run it for the hub's cluster)", printApps)
}

func statusCommand(opts *options, use, short string, show func(io.Writer, hub.Status)) *cobra.Command {
	s := &setup{options: opts}
	cmd := &cobra.Command{Use: use, Short: short, Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			in, err := s.connect()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 15*time.Second)
			defer cancel()
			raw, err := in.AskService(ctx, hubName, "status", "/status")
			if err != nil {
				return fmt.Errorf("ask the hub in the namespace %s: %w", s.namespace, err)
			}
			var st hub.Status
			if err := json.Unmarshal(raw, &st); err != nil {
				return err
			}
			show(cmd.OutOrStdout(), st)
			return nil
		}}
	s.flags(cmd, false)
	return cmd
}

func printClusters(w io.Writer, st hub.Status) {
	if len(st.Clusters) == 0 {
		fmt.Fprintln(w, "no cluster is connected")
		return
	}
	t := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(t, "CLUSTER\tLAST REPORT\tTAKES WORK\tNODES\tCPU FREE\tMEMORY FREE\tROUND TRIP")
	for _, c := range st.Clusters {
		last, nodes, cpu, memory := fmt.Sprintf("%.0f s ago", c.Seconds), "-", "-", "-"
		if c.Silent {
			last += " (silent)"
		}
		if c.Nodes > 0 {
			nodes = fmt.Sprint(c.Nodes)
			cpu = fmt.Sprintf("%.1f of %.1f", c.CPU[0], c.CPU[1])
			memory = fmt.Sprintf("%s of %s", gib(int64(c.Memory[0])), gib(int64(c.Memory[1])))
		}
		var trips []string
		for _, other := range slices.Sorted(maps.Keys(c.RoundTrip)) {
			trips = append(trips, fmt.Sprintf("%s %.0f ms", other, c.RoundTrip[other]))
		}
		fmt.Fprintf(t, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", c.Name, last, yesNo(c.TakesWork), nodes, cpu, memory, cmp.Or(strings.Join(trips, ", "), "-"))
	}
	t.Flush()
}

func printApps(w io.Writer, st hub.Status) {
	if len(st.Apps) == 0 {
		fmt.Fprintln(w, "no application is measured yet")
		return
	}
	for i, a := range st.Apps {
		if i > 0 {
			fmt.Fprintln(w)
		}
		fmt.Fprintf(w, "%s: %.0f messages/s arrive in %s\n", a.App, a.Incoming, a.Home)
		t := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintln(t, "  CLUSTER\tWORKERS\tDOES\tCAN DO\tWAITING\tSENT THERE")
		var notes []string
		for _, p := range a.Places {
			can, sent := "-", "-"
			if p.Capacity > 0 {
				can = fmt.Sprintf("%.0f/s", p.Capacity)
			}
			if p.Cluster != a.Home {
				sent = fmt.Sprintf("%.0f/s", p.Sent)
			}
			fmt.Fprintf(t, "  %s\t%d\t%.0f/s\t%s\t%d\t%s\n", p.Cluster, p.Workers, p.Done, can, p.Waiting, sent)
			if p.Ready {
				notes = append(notes, fmt.Sprintf("%s is kept ready, up to %.0f messages/s are expected", p.Cluster, a.Expected))
			}
			if p.Problem != "" {
				notes = append(notes, p.Cluster+": "+p.Problem)
			}
		}
		t.Flush()
		if a.Unplaced > 0 {
			notes = append(notes, fmt.Sprintf("no cluster can take %.0f messages/s", a.Unplaced))
		}
		for _, n := range notes {
			fmt.Fprintln(w, "  "+n)
		}
	}
}
