package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	duragentv1 "github.com/joycepoint-dev/duragent/kernel/gen/duragent/v1"
	"github.com/joycepoint-dev/duragent/kernel/gen/duragent/v1/duragentv1connect"
)

const cliVersion = "1.0.0"

type multiStringFlag []string

func (m *multiStringFlag) String() string { return strings.Join(*m, ",") }
func (m *multiStringFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}

func main() {
	if err := runCLI(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func runCLI(args []string, out io.Writer) error {
	if len(args) < 1 {
		return usageError()
	}

	switch args[0] {
	case "version":
		_, _ = fmt.Fprintf(out, "duragentctl %s\n", cliVersion)
		return nil
	case "health":
		return cmdHealth(args[1:], out)
	case "stats":
		return cmdStats(args[1:], out)
	case "run":
		if len(args) < 2 {
			return usageError()
		}
		switch args[1] {
		case "submit":
			return cmdRunSubmit(args[2:], out)
		case "inspect":
			return cmdRunInspect(args[2:], out)
		case "list":
			return cmdRunList(args[2:], out)
		case "signal":
			return cmdRunSignal(args[2:], out)
		case "fork":
			return cmdRunFork(args[2:], out)
		case "cancel":
			return cmdRunCancel(args[2:], out)
		default:
			return fmt.Errorf("unknown run subcommand %q\n%s", args[1], usageText())
		}
	default:
		return fmt.Errorf("unknown command %q\n%s", args[0], usageText())
	}
}

// parseMixedArgs parses flags and positional arguments in ANY order (e.g.
// `--kernel URL <run_id> --events` OR `<run_id> --events --kernel URL`).
func parseMixedArgs(fs *flag.FlagSet, args []string) ([]string, error) {
	var positionals []string
	var flagArgs []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			positionals = append(positionals, args[i+1:]...)
			break
		}
		if strings.HasPrefix(arg, "-") && arg != "-" {
			flagArgs = append(flagArgs, arg)
			if !strings.Contains(arg, "=") {
				name := strings.TrimLeft(arg, "-")
				if f := fs.Lookup(name); f != nil {
					if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); !ok || !bf.IsBoolFlag() {
						if i+1 < len(args) {
							i++
							flagArgs = append(flagArgs, args[i])
						}
					}
				}
			}
		} else {
			positionals = append(positionals, arg)
		}
	}
	if err := fs.Parse(flagArgs); err != nil {
		return nil, err
	}
	positionals = append(positionals, fs.Args()...)
	return positionals, nil
}

func newClient(kernelURL string) duragentv1connect.DuragentServiceClient {
	return duragentv1connect.NewDuragentServiceClient(&http.Client{Timeout: 15 * time.Second}, strings.TrimRight(kernelURL, "/"))
}

func cmdHealth(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("health", flag.ContinueOnError)
	kernelURL := fs.String("kernel", envOrDefault("DURAGENT_KERNEL_URL", "http://localhost:8080"), "Duragent kernel base URL")
	if _, err := parseMixedArgs(fs, args); err != nil {
		return err
	}
	resp, err := newClient(*kernelURL).HealthCheck(context.Background(), connect.NewRequest(&duragentv1.HealthCheckRequest{}))
	if err != nil {
		return fmt.Errorf("health check failed: %w", err)
	}
	_, _ = fmt.Fprintf(out, "status=%s version=%s\n", resp.Msg.Status, resp.Msg.Version)
	return nil
}

func cmdStats(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("stats", flag.ContinueOnError)
	kernelURL := fs.String("kernel", envOrDefault("DURAGENT_KERNEL_URL", "http://localhost:8080"), "Duragent kernel base URL")
	asJSON := fs.Bool("json", false, "Output raw JSON")
	if _, err := parseMixedArgs(fs, args); err != nil {
		return err
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(strings.TrimRight(*kernelURL, "/") + "/api/stats")
	if err != nil {
		return fmt.Errorf("fetch stats: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("stats endpoint returned %d: %s", resp.StatusCode, string(body))
	}
	if *asJSON {
		_, _ = fmt.Fprintln(out, string(body))
		return nil
	}
	var stats struct {
		Version          string           `json:"version"`
		StatusCounts     map[string]int64 `json:"status_counts"`
		TotalRuns        int64            `json:"total_runs"`
		TotalEvents      int64            `json:"total_events"`
		TotalUSDUsed     float64          `json:"total_usd_used"`
		ActiveWorkers    int64            `json:"active_workers"`
		PendingApprovals int64            `json:"pending_approvals"`
	}
	if err := json.Unmarshal(body, &stats); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "Duragent Kernel %s\n", stats.Version)
	_, _ = fmt.Fprintf(out, "  Total Runs:        %d (events=%d)\n", stats.TotalRuns, stats.TotalEvents)
	_, _ = fmt.Fprintf(out, "  Active Workers:    %d\n", stats.ActiveWorkers)
	_, _ = fmt.Fprintf(out, "  Pending Approvals: %d\n", stats.PendingApprovals)
	_, _ = fmt.Fprintf(out, "  Total USD Spent:   $%.6f\n", stats.TotalUSDUsed)
	for _, s := range []string{"QUEUED", "RUNNING", "SUSPENDED", "COMPLETED", "FAILED", "CANCELED"} {
		_, _ = fmt.Fprintf(out, "  %-10s         %d\n", s, stats.StatusCounts[s])
	}
	return nil
}

func cmdRunSubmit(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("run submit", flag.ContinueOnError)
	kernelURL := fs.String("kernel", envOrDefault("DURAGENT_KERNEL_URL", "http://localhost:8080"), "Kernel URL")
	inputJSON := fs.String("input", "{}", "Input JSON payload")
	version := fs.String("version", "v1", "Workflow version")
	priority := fs.Int("priority", 100, "Scheduling priority")
	maxSteps := fs.Int("max-steps", 100, "Maximum steps")
	budgetUSD := fs.Float64("budget-usd", 1.0, "USD budget limit")
	positional, err := parseMixedArgs(fs, args)
	if err != nil {
		return err
	}
	if len(positional) < 1 {
		return fmt.Errorf("agent_type is required: duragentctl run submit <agent_type> [--input JSON]")
	}

	resp, err := newClient(*kernelURL).SubmitRun(context.Background(), connect.NewRequest(&duragentv1.SubmitRunRequest{
		AgentType:       positional[0],
		WorkflowVersion: *version,
		InputJson:       *inputJSON,
		Priority:        int32(*priority),
		MaxSteps:        int32(*maxSteps),
		BudgetUsdLimit:  *budgetUSD,
	}))
	if err != nil {
		return err
	}
	r := resp.Msg.Run
	_, _ = fmt.Fprintf(out, "run_id=%s agent=%s@%s status=%s budget=$%.4f\n",
		r.RunId, r.AgentType, r.WorkflowVersion, r.Status.String(), r.BudgetUsdLimit)
	return nil
}

func cmdRunInspect(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("run inspect", flag.ContinueOnError)
	kernelURL := fs.String("kernel", envOrDefault("DURAGENT_KERNEL_URL", "http://localhost:8080"), "Kernel URL")
	includeEvents := fs.Bool("events", false, "Include WAL event timeline")
	positional, err := parseMixedArgs(fs, args)
	if err != nil {
		return err
	}
	if len(positional) < 1 {
		return fmt.Errorf("run_id is required: duragentctl run inspect <run_id> [--events]")
	}

	resp, err := newClient(*kernelURL).GetRun(context.Background(), connect.NewRequest(&duragentv1.GetRunRequest{
		RunId:         positional[0],
		IncludeEvents: *includeEvents,
	}))
	if err != nil {
		return err
	}
	r := resp.Msg.Run
	_, _ = fmt.Fprintf(out, "Run:     %s\n", r.RunId)
	_, _ = fmt.Fprintf(out, "Agent:   %s@%s\n", r.AgentType, r.WorkflowVersion)
	_, _ = fmt.Fprintf(out, "Status:  %s (seq=%d/%d)\n", r.Status.String(), r.CurrentSeq, r.MaxSteps)
	_, _ = fmt.Fprintf(out, "Budget:  $%.6f / $%.6f\n", r.BudgetUsdUsed, r.BudgetUsdLimit)
	if r.ForkedFromRun != "" {
		_, _ = fmt.Fprintf(out, "Forked:  from %s @ seq=%d\n", r.ForkedFromRun, r.ForkedFromSeq)
	}
	if r.WaitingSignal != "" {
		_, _ = fmt.Fprintf(out, "Waiting: signal=%s\n", r.WaitingSignal)
	}
	if r.OutputJson != "" {
		_, _ = fmt.Fprintf(out, "Output:  %s\n", r.OutputJson)
	}
	if r.ErrorMessage != "" {
		_, _ = fmt.Fprintf(out, "Error:   %s\n", r.ErrorMessage)
	}
	if *includeEvents {
		_, _ = fmt.Fprintf(out, "Events (%d):\n", len(resp.Msg.Events))
		for _, ev := range resp.Msg.Events {
			_, _ = fmt.Fprintf(out, "  #%d %-26s step=%-20s latency=%dms cost=$%.6f payload=%s\n",
				ev.Seq, ev.EventType.String(), ev.StepName, ev.LatencyMs, ev.CostUsd, ev.PayloadJson)
		}
	}
	return nil
}

func parseRunStatusFlag(s string) (duragentv1.RunStatus, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "":
		return duragentv1.RunStatus_RUN_STATUS_UNSPECIFIED, nil
	case "QUEUED":
		return duragentv1.RunStatus_RUN_STATUS_QUEUED, nil
	case "RUNNING":
		return duragentv1.RunStatus_RUN_STATUS_RUNNING, nil
	case "SUSPENDED":
		return duragentv1.RunStatus_RUN_STATUS_SUSPENDED, nil
	case "COMPLETED":
		return duragentv1.RunStatus_RUN_STATUS_COMPLETED, nil
	case "FAILED":
		return duragentv1.RunStatus_RUN_STATUS_FAILED, nil
	case "CANCELED":
		return duragentv1.RunStatus_RUN_STATUS_CANCELED, nil
	default:
		return duragentv1.RunStatus_RUN_STATUS_UNSPECIFIED, fmt.Errorf("invalid status %q (expected QUEUED|RUNNING|SUSPENDED|COMPLETED|FAILED|CANCELED)", s)
	}
}

func cmdRunList(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("run list", flag.ContinueOnError)
	kernelURL := fs.String("kernel", envOrDefault("DURAGENT_KERNEL_URL", "http://localhost:8080"), "Kernel URL")
	statusStr := fs.String("status", "", "Filter by status (QUEUED|RUNNING|SUSPENDED|COMPLETED|FAILED|CANCELED)")
	agentType := fs.String("agent-type", "", "Filter by agent_type")
	limit := fs.Int("limit", 25, "Max runs to list")
	if _, err := parseMixedArgs(fs, args); err != nil {
		return err
	}
	statusFilter, err := parseRunStatusFlag(*statusStr)
	if err != nil {
		return err
	}
	resp, err := newClient(*kernelURL).ListRuns(context.Background(), connect.NewRequest(&duragentv1.ListRunsRequest{
		StatusFilter: statusFilter,
		AgentType:    *agentType,
		Limit:        int32(*limit),
	}))
	if err != nil {
		return err
	}
	for _, r := range resp.Msg.Runs {
		_, _ = fmt.Fprintf(out, "%s  %-22s %-20s seq=%-3d $%.6f\n",
			r.RunId, r.AgentType+"@"+r.WorkflowVersion, r.Status.String(), r.CurrentSeq, r.BudgetUsdUsed)
	}
	return nil
}

func cmdRunSignal(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("run signal", flag.ContinueOnError)
	kernelURL := fs.String("kernel", envOrDefault("DURAGENT_KERNEL_URL", "http://localhost:8080"), "Kernel URL")
	payload := fs.String("payload", "{}", "Signal payload JSON")
	positional, err := parseMixedArgs(fs, args)
	if err != nil {
		return err
	}
	if len(positional) < 2 {
		return fmt.Errorf("usage: duragentctl run signal <run_id> <signal_name> [--payload JSON]")
	}
	resp, err := newClient(*kernelURL).SendSignal(context.Background(), connect.NewRequest(&duragentv1.SendSignalRequest{
		TargetRunId: positional[0],
		SignalName:  positional[1],
		PayloadJson: *payload,
	}))
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "signal_id=%s run_woken=%t\n", resp.Msg.Signal.SignalId, resp.Msg.RunWoken)
	return nil
}

func cmdRunFork(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("run fork", flag.ContinueOnError)
	kernelURL := fs.String("kernel", envOrDefault("DURAGENT_KERNEL_URL", "http://localhost:8080"), "Kernel URL")
	fromSeq := fs.Int("from-seq", 0, "Copy events 1..from-seq")
	overrideModel := fs.String("override-model", "", "Override LLM model for new steps")
	overridePrompt := fs.String("override-prompt", "", "Prepend system prompt override for new steps")
	overrideInput := fs.String("override-input", "", "Override input JSON")
	var overrideEvents multiStringFlag
	fs.Var(&overrideEvents, "override-event", "Override event payload as seq=JSON (repeatable)")
	positional, err := parseMixedArgs(fs, args)
	if err != nil {
		return err
	}
	if len(positional) < 1 {
		return fmt.Errorf("usage: duragentctl run fork <run_id> --from-seq N [--override-model M]")
	}

	evMap := make(map[int32]string, len(overrideEvents))
	for _, entry := range overrideEvents {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			return fmt.Errorf("invalid --override-event %q (expected seq=JSON)", entry)
		}
		seqNum, err := strconv.Atoi(strings.TrimSpace(k))
		if err != nil {
			return fmt.Errorf("invalid seq in --override-event %q: %w", entry, err)
		}
		evMap[int32(seqNum)] = v
	}

	resp, err := newClient(*kernelURL).ForkRun(context.Background(), connect.NewRequest(&duragentv1.ForkRunRequest{
		SourceRunId:           positional[0],
		FromSeq:               int32(*fromSeq),
		OverrideModel:         *overrideModel,
		OverridePrompt:        *overridePrompt,
		OverrideInputJson:     *overrideInput,
		OverrideEventPayloads: evMap,
	}))
	if err != nil {
		return err
	}
	r := resp.Msg.Run
	_, _ = fmt.Fprintf(out, "forked_run_id=%s from=%s@seq=%d status=%s\n",
		r.RunId, r.ForkedFromRun, r.ForkedFromSeq, r.Status.String())
	return nil
}

func cmdRunCancel(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("run cancel", flag.ContinueOnError)
	kernelURL := fs.String("kernel", envOrDefault("DURAGENT_KERNEL_URL", "http://localhost:8080"), "Kernel URL")
	cascade := fs.Bool("cascade", false, "Cascade cancellation to all child runs")
	reason := fs.String("reason", "canceled via duragentctl", "Cancellation reason")
	positional, err := parseMixedArgs(fs, args)
	if err != nil {
		return err
	}
	if len(positional) < 1 {
		return fmt.Errorf("usage: duragentctl run cancel <run_id> [--cascade]")
	}
	resp, err := newClient(*kernelURL).CancelRun(context.Background(), connect.NewRequest(&duragentv1.CancelRunRequest{
		RunId:   positional[0],
		Cascade: *cascade,
		Reason:  *reason,
	}))
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "canceled_count=%d\n", resp.Msg.CanceledCount)
	return nil
}

func usageError() error {
	return fmt.Errorf("%s", usageText())
}

func usageText() string {
	return `Usage: duragentctl <command> [args]
Commands:
  version
  health [--kernel URL]
  stats  [--kernel URL] [--json]
  run submit  <agent_type> [--input JSON] [--version v1] [--budget-usd 1.0] [--max-steps 100]
  run inspect <run_id> [--events]
  run list    [--status STATUS] [--agent-type NAME] [--limit 25]
  run signal  <run_id> <signal_name> [--payload JSON]
  run fork    <run_id> --from-seq N [--override-model M] [--override-prompt P] [--override-event seq=JSON]
  run cancel  <run_id> [--cascade] [--reason TEXT]`
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
