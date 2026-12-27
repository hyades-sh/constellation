package cli

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/kemalcanbora/constellation/internal/headscale"
	"github.com/kemalcanbora/constellation/internal/managed"
)

const (
	managedTokenVariable = "CONSTELLATION_TOKEN"
	controlAdminVariable = "CONTROL_ADMIN_TOKEN"
	inviteCodeVariable   = "CONTROL_INVITE_CODE"
	resendKeyVariable    = "RESEND_API_KEY"
	resendAltVariable    = "RESEND_API"
	notifyEmailVariable  = "CONTROL_NOTIFY_EMAIL"
)

func newControlCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "control",
		Short: "Run or administer the multi-tenant Managed Headscale control plane",
		Long: "Run or administer the multi-tenant Managed Headscale control plane. " +
			"The control plane keeps HEADSCALE_API_KEY private on the server and gives each customer a scoped " +
			"CONSTELLATION_TOKEN restricted to a single isolated Headscale tenant.",
	}
	cmd.AddCommand(
		newControlServeCommand(),
		newControlTenantCommand(),
	)
	return cmd
}

func newControlServeCommand() *cobra.Command {
	var listen, hsInternal, hsPublic, controlPublic, statePath, inviteCodesRaw, emailFrom, notifyEmail string
	var keyTTL time.Duration
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the Managed Headscale control plane HTTP server",
		Long: "Run the Managed Headscale control plane HTTP server next to Headscale. " +
			"Reads " + apiKeyVariable + " (Headscale API key), " + controlAdminVariable + " (operator admin token), " +
			"optional " + inviteCodeVariable + " (comma-separated invite codes to enable the self-serve portal), " +
			"and optional " + resendKeyVariable + " / " + resendAltVariable + " (Resend email API key) from the environment.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := validateHTTPSURL("headscale-public", hsPublic); err != nil {
				return err
			}
			if controlPublic != "" {
				if err := validateHTTPSURL("control-public", controlPublic); err != nil {
					return err
				}
			}
			hsAPIKey := headscaleAPIKey()
			if hsAPIKey == "" {
				return fmt.Errorf("set %s in the environment", apiKeyVariable)
			}
			adminToken := strings.TrimSpace(os.Getenv(controlAdminVariable))
			if adminToken == "" {
				return fmt.Errorf("set %s in the environment", controlAdminVariable)
			}
			hsClient, err := headscale.New(hsInternal, hsAPIKey, nil)
			if err != nil {
				return err
			}
			store, err := managed.OpenStore(statePath)
			if err != nil {
				return err
			}
			if inviteCodesRaw == "" {
				inviteCodesRaw = os.Getenv(inviteCodeVariable)
			}
			var inviteCodes []string
			for _, part := range strings.Split(inviteCodesRaw, ",") {
				if c := strings.TrimSpace(part); c != "" {
					inviteCodes = append(inviteCodes, c)
				}
			}
			resendKey := strings.TrimSpace(os.Getenv(resendKeyVariable))
			if resendKey == "" {
				resendKey = strings.TrimSpace(os.Getenv(resendAltVariable))
			}
			var mailer managed.Mailer
			if resendKey != "" {
				mailer = managed.NewResendMailer(resendKey, emailFrom, "", nil)
			}
			if notifyEmail == "" {
				notifyEmail = strings.TrimSpace(os.Getenv(notifyEmailVariable))
			}
			handler, err := managed.NewServer(managed.Config{
				Headscale:       hsClient,
				Store:           store,
				HeadscalePublic: hsPublic,
				ControlPublic:   controlPublic,
				AdminToken:      adminToken,
				InviteCodes:     inviteCodes,
				Mailer:          mailer,
				NotifyEmail:     notifyEmail,
				KeyTTL:          keyTTL,
			})
			if err != nil {
				return err
			}
			srv := &http.Server{
				Addr:              listen,
				Handler:           handler,
				ReadHeaderTimeout: 10 * time.Second,
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			go func() {
				<-ctx.Done()
				shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = srv.Shutdown(shutCtx)
			}()
			log.Printf("constellation control plane listening on %s (headscale internal=%s public=%s portal=%v resend=%v state=%s)",
				listen, hsInternal, hsPublic, len(inviteCodes) > 0, mailer != nil, statePath)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				return err
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&listen, "listen", ":8090", "HTTP address to listen on")
	cmd.Flags().StringVar(&hsInternal, "headscale-internal", "http://headscale:8080", "internal Headscale URL reachable by this server")
	cmd.Flags().StringVar(&hsPublic, "headscale-public", "", "public https Headscale URL returned to customer Tailscale clients (required)")
	cmd.Flags().StringVar(&controlPublic, "control-public", "", "public https URL of this control plane shown in portal and welcome emails (e.g. https://lupiso.com/constellation)")
	cmd.Flags().StringVar(&statePath, "state", "/var/lib/constellation-control/tenants.json", "path to persist hashed tenant tokens")
	cmd.Flags().StringVar(&inviteCodesRaw, "invite-code", "", "comma-separated beta invite codes to enable the self-serve portal (default: $"+inviteCodeVariable+")")
	cmd.Flags().StringVar(&emailFrom, "email-from", "Constellation <onboarding@resend.dev>", "From address used when sending Resend welcome emails")
	cmd.Flags().StringVar(&notifyEmail, "notify-email", "", "operator email to notify when a new beta tenant signs up (default: $"+notifyEmailVariable+")")
	cmd.Flags().DurationVar(&keyTTL, "key-ttl", headscale.DefaultKeyTTL, "lifetime of single-use pre-auth keys minted for tenants")
	_ = cmd.MarkFlagRequired("headscale-public")
	return cmd
}

func newControlTenantCommand() *cobra.Command {
	var controlURL string
	cmd := &cobra.Command{
		Use:   "tenant",
		Short: "Create, list, or delete isolated tenants on a running control plane",
		Long: "Create, list, or delete isolated tenants on a running constellation control server. " +
			"Requires " + controlAdminVariable + " in the environment.",
	}
	cmd.PersistentFlags().StringVar(&controlURL, "url", "http://127.0.0.1:8090", "URL of the constellation control server")

	client := func() (*managed.Client, error) {
		tok := strings.TrimSpace(os.Getenv(controlAdminVariable))
		if tok == "" {
			return nil, fmt.Errorf("set %s in the environment", controlAdminVariable)
		}
		return managed.NewClient(controlURL, tok, nil)
	}

	var createName string
	createCmd := &cobra.Command{
		Use:   "create",
		Short: "Create an isolated tenant and print its one-time customer token",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			c, err := client()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 30*time.Second)
			defer cancel()
			resp, err := c.CreateTenant(ctx, createName)
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "tenant:    %s (headscale user id %s)\n", resp.Tenant, resp.UserID)
			fmt.Fprintf(out, "headscale: %s\n", resp.HeadscaleURL)
			fmt.Fprintf(out, "token:     %s\n", resp.Token)
			fmt.Fprintln(out, "keep this token secret — it is only shown once; give it to the customer as CONSTELLATION_TOKEN")
			return nil
		},
	}
	createCmd.Flags().StringVar(&createName, "name", "", "lowercase tenant name (required)")
	_ = createCmd.MarkFlagRequired("name")

	listCmd := &cobra.Command{
		Use:   "list",
		Short: "List active managed tenant tokens",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			c, err := client()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 15*time.Second)
			defer cancel()
			tenants, err := c.ListTenants(ctx)
			if err != nil {
				return err
			}
			w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 2, 2, ' ', 0)
			fmt.Fprintln(w, "TENANT\tUSER ID\tEMAIL\tTOKEN PREFIX\tCREATED")
			for _, t := range tenants {
				email := t.Email
				if email == "" {
					email = "-"
				}
				fmt.Fprintf(w, "%s\t%s\t%s\t%s...\t%s\n", t.Tenant, t.UserID, email, t.TokenPrefix, t.CreatedAt.UTC().Format(time.RFC3339))
			}
			return w.Flush()
		},
	}

	var deleteName string
	deleteCmd := &cobra.Command{
		Use:   "delete",
		Short: "Revoke a tenant's tokens, delete its Headscale nodes, and remove its ACL grant",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			c, err := client()
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 30*time.Second)
			defer cancel()
			resp, err := c.DeleteTenant(ctx, deleteName)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "deleted tenant %q: %d token(s) revoked, %d Headscale node(s) deleted, aclUpdated=%v\n",
				resp.Tenant, resp.TokensRevoked, resp.NodesDeleted, resp.ACLChanged)
			return nil
		},
	}
	deleteCmd.Flags().StringVar(&deleteName, "name", "", "tenant name to delete (required)")
	_ = deleteCmd.MarkFlagRequired("name")

	cmd.AddCommand(createCmd, listCmd, deleteCmd)
	return cmd
}
