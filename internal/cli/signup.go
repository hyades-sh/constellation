package cli

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/kemalcanbora/constellation/internal/headscale"
	"github.com/kemalcanbora/constellation/internal/managed"
)

func newSignupCommand() *cobra.Command {
	var managedURL, email, tenant, inviteCode string
	cmd := &cobra.Command{
		Use:   "signup",
		Short: "Register an isolated tenant on a Managed control plane via email verification",
		Long: "Register an isolated tenant on a Constellation Managed control plane. " +
			"Validates your beta invite code, sends a 6-digit verification code to your email, " +
			"and prints your one-time CONSTELLATION_TOKEN once verified.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := validateHTTPSURL("managed", managedURL); err != nil {
				return err
			}
			client, err := managed.NewPublicClient(managedURL, nil)
			if err != nil {
				return err
			}
			return runSignup(cmd.Context(), client, managedURL, email, tenant, inviteCode, cmd.InOrStdin(), cmd.OutOrStdout())
		},
	}
	cmd.Flags().StringVar(&managedURL, "managed", "", "URL of the Constellation Managed control plane (required, e.g. https://lupiso.com/constellation)")
	cmd.Flags().StringVar(&email, "email", "", "work email address (prompted if omitted)")
	cmd.Flags().StringVar(&tenant, "tenant", "", "lowercase tenant name, e.g. acme (prompted if omitted)")
	cmd.Flags().StringVar(&inviteCode, "invite-code", "", "beta invite code (prompted if omitted)")
	_ = cmd.MarkFlagRequired("managed")
	return cmd
}

func runSignup(ctx context.Context, client *managed.Client, managedURL, email, tenant, inviteCode string, in io.Reader, out io.Writer) error {
	reader := bufio.NewReader(in)
	prompt := func(label string) (string, error) {
		fmt.Fprint(out, label)
		line, err := reader.ReadString('\n')
		if err != nil && len(line) == 0 {
			return "", fmt.Errorf("read input: %w", err)
		}
		return strings.TrimSpace(line), nil
	}

	var err error
	if email == "" {
		if email, err = prompt("Work email: "); err != nil {
			return err
		}
	}
	if tenant == "" {
		if tenant, err = prompt("Tenant name (lowercase, e.g. acme): "); err != nil {
			return err
		}
	}
	tenant = strings.ToLower(strings.TrimSpace(tenant))
	if err := headscale.ValidateTenant(tenant); err != nil {
		return err
	}
	if inviteCode == "" {
		if inviteCode, err = prompt("Beta invite code: "); err != nil {
			return err
		}
	}

	startCtx, cancelStart := context.WithTimeout(ctx, 20*time.Second)
	defer cancelStart()
	started, err := client.StartSignup(startCtx, managed.PortalStartRequest{
		Email:      strings.TrimSpace(email),
		Tenant:     tenant,
		InviteCode: strings.TrimSpace(inviteCode),
	})
	if err != nil {
		return err
	}
	mins := started.ExpiresInSeconds / 60
	if mins < 1 {
		mins = 10
	}
	fmt.Fprintf(out, "\nSent a 6-digit verification code to %s (expires in %d min).\n", started.Email, mins)
	fmt.Fprintln(out, "Check your inbox (and Spam/Promotions).")

	const maxCodeAttempts = 3
	var res managed.PortalSignupResponse
	for attempt := 1; attempt <= maxCodeAttempts; attempt++ {
		code, err := prompt("Enter 6-digit verification code: ")
		if err != nil {
			return err
		}
		verifyCtx, cancelVerify := context.WithTimeout(ctx, 30*time.Second)
		res, err = client.VerifySignup(verifyCtx, started.ChallengeID, code)
		cancelVerify()
		if err == nil {
			break
		}
		if attempt < maxCodeAttempts && (strings.Contains(err.Error(), "invalid verification code") || strings.Contains(err.Error(), "6-digit verification code")) {
			left := maxCodeAttempts - attempt
			fmt.Fprintf(out, "Invalid code (%d attempt(s) remaining).\n", left)
			continue
		}
		return err
	}

	base := res.ControlURL
	if base == "" {
		base = strings.TrimRight(managedURL, "/")
	}
	fmt.Fprintf(out, "\nTenant %q is ready (isolated Headscale ACL: tcp:7443, tcp:7444).\n", res.Tenant)
	if res.EmailSent {
		fmt.Fprintf(out, "Quickstart instructions were also emailed to %s.\n", res.Email)
	}
	fmt.Fprintln(out, "\nYour one-time CONSTELLATION_TOKEN (save it now — shown once):")
	fmt.Fprintf(out, "  %s\n\n", res.Token)
	fmt.Fprintln(out, "Next steps:")
	fmt.Fprintf(out, "  export CONSTELLATION_TOKEN=%q\n", res.Token)
	fmt.Fprintf(out, "  constellation --context cluster-1 init --managed %s\n", base)
	fmt.Fprintln(out, "  constellation --context cluster-1 token --name cluster-1 --out cluster-1.token")
	fmt.Fprintln(out, "  constellation --context cluster-1 token --name cluster-2 --out cluster-2.token")
	fmt.Fprintln(out, "  constellation --context cluster-1 join --token-file cluster-1.token --namespace my-app")
	fmt.Fprintln(out, "  constellation --context cluster-2 join --token-file cluster-2.token --install-apps")
	fmt.Fprintln(out, "  constellation --context cluster-1 ui")
	return nil
}
