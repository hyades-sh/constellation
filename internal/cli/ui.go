package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/kemalcanbora/constellation/internal/hub"
)

func newUICommand(opts *options) *cobra.Command {
	s := &setup{options: opts}
	var listen string
	var noOpen, demo bool
	cmd := &cobra.Command{
		Use:   "ui",
		Short: "Open the read-only web dashboard for connected clusters, nodes, GPUs and queue flows",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var fetch func(context.Context) ([]byte, error)
			if demo {
				started := time.Now()
				fetch = func(context.Context) ([]byte, error) {
					return json.Marshal(demoStatus(time.Now(), started))
				}
			} else {
				in, err := s.connect()
				if err != nil {
					return err
				}
				fetch = func(ctx context.Context) ([]byte, error) {
					call, cancel := context.WithTimeout(ctx, 10*time.Second)
					defer cancel()
					raw, err := in.AskService(call, hubName, "status", "/status")
					if err != nil {
						return nil, fmt.Errorf("ask the hub in namespace %s: %w", s.namespace, err)
					}
					return raw, nil
				}
			}
			ln, err := net.Listen("tcp", listen)
			if err != nil {
				return err
			}
			url := "http://" + ln.Addr().String()
			srv := &http.Server{Handler: hub.UIHandler(fetch), ReadHeaderTimeout: 5 * time.Second}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			go func() {
				<-ctx.Done()
				shut, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				_ = srv.Shutdown(shut)
			}()
			mode := "live (" + s.namespace + ")"
			if demo {
				mode = "demo"
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Constellation UI [%s]: %s\n", mode, url)
			if !noOpen {
				openBrowser(url)
			}
			if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
				return err
			}
			return nil
		},
	}
	s.flags(cmd, false)
	cmd.Flags().StringVar(&listen, "listen", "127.0.0.1:7445", "local address for the dashboard")
	cmd.Flags().BoolVar(&noOpen, "no-open", false, "do not automatically open the browser")
	cmd.Flags().BoolVar(&demo, "demo", false, "serve simulated multi-cluster GPU and queue data without a live hub")
	return cmd
}

func openBrowser(url string) {
	var name string
	var args []string
	switch runtime.GOOS {
	case "darwin":
		name, args = "open", []string{url}
	case "linux":
		name, args = "xdg-open", []string{url}
	default:
		return
	}
	_ = exec.Command(name, args...).Start()
}

// demoStatus builds a realistic animated multi-cluster snapshot for local UI previews and demos.
func demoStatus(now, started time.Time) hub.Status {
	t := now.Sub(started).Seconds()
	wave := 0.5 + 0.5*math.Sin(t/12.0)
	rdIn := 210 + 55*wave
	rdCap := 186.0
	rdSent := max(0, rdIn-rdCap/1.1)
	mqIn := 165 + 40*math.Cos(t/15.0)
	mqSent := max(0, mqIn-155/1.1)
	gpuIn := 4.8 + 1.8*wave
	gpuSent := max(0, gpuIn-1.9/1.1)

	var tl []hub.TimelinePoint
	for i := 45; i >= 0; i-- {
		pt := now.Add(-time.Duration(i*5) * time.Second)
		tt := pt.Sub(started).Seconds()
		w := 0.5 + 0.5*math.Sin(tt/12.0)
		ri := 210 + 55*w
		rs := max(0, ri-rdCap/1.1)
		mi := 165 + 40*math.Cos(tt/15.0)
		ms := max(0, mi-155/1.1)
		gi := 4.8 + 1.8*w
		gs := max(0, gi-1.9/1.1)
		tl = append(tl, hub.TimelinePoint{
			At: pt.UnixMilli(),
			Apps: map[string]hub.AppSnapshot{
				"shop/orders":     {Incoming: ri, Done: ri - 2, Sent: rs, Waiting: int64(25 + 40*w)},
				"billing/events":  {Incoming: mi, Done: mi - 1, Sent: ms, Waiting: int64(18 + 30*w)},
				"ai/vision-batch": {Incoming: gi, Done: gi - 0.1, Sent: gs, Waiting: int64(4 + 5*w)},
			},
		})
	}
	const gib = 1024 * 1024 * 1024
	return hub.Status{
		Round: 5,
		Clusters: []hub.ClusterStatus{
			{
				Name: "k3s-pc", Seconds: 1.2, TakesWork: false, Nodes: 1,
				CPU: [2]float64{11.4, 16}, Memory: [2]float64{24.2 * gib, 31.2 * gib}, GPU: [2]int{0, 1},
				RoundTrip: map[string]float64{"agx15": 69, "cloud-gpu": 34},
				NodeList: []hub.NodeStatus{
					{Name: "kbora-ms-7c79", Arch: "amd64", Ready: true, Schedulable: true,
						CPU: [2]float64{11.4, 16}, Memory: [2]float64{24.2 * gib, 31.2 * gib},
						GPU: [2]int{0, 1}, GPUModel: "RTX-4080", Pods: [2]int{18, 110}},
				},
			},
			{
				Name: "agx15", Seconds: 0.8, TakesWork: true, Nodes: 4,
				CPU: [2]float64{36.2, 44}, Memory: [2]float64{102.5 * gib, 135.3 * gib}, GPU: [2]int{1, 4},
				RoundTrip: map[string]float64{"k3s-pc": 70, "cloud-gpu": 52},
				NodeList: []hub.NodeStatus{
					{Name: "agx2", Arch: "arm64", Ready: true, Schedulable: true,
						CPU: [2]float64{6.4, 8}, Memory: [2]float64{24.1 * gib, 30.8 * gib},
						GPU: [2]int{0, 1}, GPUModel: "Xavier-gv11b", Pods: [2]int{14, 110}},
					{Name: "agx12", Arch: "arm64", Ready: true, Schedulable: true,
						CPU: [2]float64{9.8, 12}, Memory: [2]float64{26.4 * gib, 34.8 * gib},
						GPU: [2]int{0, 1}, GPUModel: "Orin-ga10b", Pods: [2]int{16, 110}},
					{Name: "agx13", Arch: "arm64", Ready: true, Schedulable: true,
						CPU: [2]float64{10.1, 12}, Memory: [2]float64{25.8 * gib, 34.8 * gib},
						GPU: [2]int{0, 1}, GPUModel: "Orin-ga10b", Pods: [2]int{15, 110}},
					{Name: "agx15", Arch: "arm64", Ready: true, Schedulable: true,
						CPU: [2]float64{9.9, 12}, Memory: [2]float64{26.2 * gib, 34.9 * gib},
						GPU: [2]int{1, 1}, GPUModel: "Orin-ga10b", Pods: [2]int{12, 110}},
				},
			},
			{
				Name: "cloud-gpu", Seconds: 2.1, TakesWork: true, Nodes: 2,
				CPU: [2]float64{28.0, 32}, Memory: [2]float64{112.0 * gib, 128.0 * gib}, GPU: [2]int{4, 4},
				RoundTrip: map[string]float64{"k3s-pc": 34, "agx15": 52},
				NodeList: []hub.NodeStatus{
					{Name: "gpu-pool-01", Arch: "amd64", Ready: true, Schedulable: true,
						CPU: [2]float64{14.0, 16}, Memory: [2]float64{56.0 * gib, 64.0 * gib},
						GPU: [2]int{2, 2}, GPUModel: "NVIDIA-A10G", Pods: [2]int{9, 110}},
					{Name: "gpu-pool-02", Arch: "amd64", Ready: true, Schedulable: true,
						CPU: [2]float64{14.0, 16}, Memory: [2]float64{56.0 * gib, 64.0 * gib},
						GPU: [2]int{2, 2}, GPUModel: "NVIDIA-A10G", Pods: [2]int{8, 110}},
				},
			},
		},
		Apps: []hub.AppStatus{
			{
				App: "shop/orders", Home: "k3s-pc", Broker: "redis", SloMs: 2000,
				Incoming: rdIn, Expected: 295,
				Places: []hub.PlaceStatus{
					{Cluster: "k3s-pc", Workers: 1, Done: rdCap, Capacity: rdCap, Waiting: int64(20 + 25*wave), Fits: 4, MayAdd: 0, Nodes: []string{"kbora-ms-7c79"}},
					{Cluster: "agx15", Workers: 1, Done: rdSent, Capacity: 112, Waiting: 6, Sent: rdSent, Fits: 8, MayAdd: 3, Nodes: []string{"agx12"}},
				},
			},
			{
				App: "billing/events", Home: "k3s-pc", Broker: "rabbitmq", SloMs: 2000,
				Incoming: mqIn, Expected: 230,
				Places: []hub.PlaceStatus{
					{Cluster: "k3s-pc", Workers: 1, Done: min(mqIn, 155), Capacity: 155, Waiting: int64(14 + 22*wave), Fits: 4, MayAdd: 0, Nodes: []string{"kbora-ms-7c79"}},
					{Cluster: "agx15", Workers: 1, Done: mqSent, Capacity: 98, Waiting: 4, Sent: mqSent, Ready: mqSent == 0, Fits: 8, MayAdd: 3, Nodes: []string{"agx12"}},
				},
			},
			{
				App: "ai/vision-batch", Home: "k3s-pc", Broker: "redis", SloMs: 300000,
				Incoming: gpuIn, Expected: 7.5,
				Places: []hub.PlaceStatus{
					{Cluster: "k3s-pc", Workers: 1, Done: 1.9, Capacity: 1.9, Waiting: 3, Fits: 0, MayAdd: 3, Nodes: []string{"kbora-ms-7c79"}},
					{Cluster: "agx15", Workers: 3, Done: gpuSent, Capacity: 3.85, Waiting: 2, Sent: gpuSent, Fits: 1, MayAdd: 1, Nodes: []string{"agx2", "agx12", "agx13"}},
					{Cluster: "cloud-gpu", Workers: 0, Done: 0, Capacity: 0, Waiting: 0, Sent: 0, Ready: true, Fits: 4, MayAdd: 4},
				},
			},
		},
		Timeline: tl,
	}
}
