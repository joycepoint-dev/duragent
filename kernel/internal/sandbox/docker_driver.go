package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// DockerDriver runs untrusted scripts inside an ephemeral, capability-dropped Docker container
// with --network=none, --read-only, --cap-drop=ALL, --pids-limit, CPU/Memory limits, and hard timeout.
type DockerDriver struct {
	DefaultImage string
	DockerBinary string
}

// NewDockerDriver creates a restricted Docker container SandboxDriver.
func NewDockerDriver(defaultImage string) *DockerDriver {
	if defaultImage == "" {
		defaultImage = "alpine:3.20"
	}
	return &DockerDriver{
		DefaultImage: defaultImage,
		DockerBinary: "docker",
	}
}

func (d *DockerDriver) Name() string {
	return "docker"
}

// BuildArgs constructs the hardened `docker run` argument vector (exported for security unit tests).
func (d *DockerDriver) BuildArgs(containerName string, req ExecRequest) ([]string, error) {
	if len(req.Command) == 0 {
		return nil, fmt.Errorf("command is required for docker sandbox")
	}
	image := req.Image
	if image == "" {
		image = d.DefaultImage
	}
	memMB := req.MemoryMB
	if memMB <= 0 {
		memMB = 128
	}
	cpus := req.CPUCores
	if cpus <= 0 {
		cpus = 0.5
	}

	args := []string{
		"run",
		"--rm",
		"--name", containerName,
		"--read-only",
		"--cap-drop=ALL",
		"--security-opt=no-new-privileges",
		"--pids-limit=64",
		fmt.Sprintf("--memory=%dm", memMB),
		fmt.Sprintf("--memory-swap=%dm", memMB),
		fmt.Sprintf("--cpus=%.2f", cpus),
		"--tmpfs", "/tmp:rw,noexec,nosuid,size=16m",
	}
	if !req.AllowNetwork {
		args = append(args, "--network=none")
	}

	// Explicitly pass ONLY caller-approved safe env vars; NEVER inherit host env!
	keys := make([]string, 0, len(req.Env))
	for k := range req.Env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		args = append(args, "-e", k+"="+req.Env[k])
	}

	args = append(args, image)
	args = append(args, req.Command...)
	return args, nil
}

func (d *DockerDriver) Execute(ctx context.Context, req ExecRequest) (*ExecResult, error) {
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	containerName := "duragent-sbx-" + uuid.New().String()[:12]
	args, err := d.BuildArgs(containerName, req)
	if err != nil {
		return nil, err
	}

	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()
	cmd := exec.CommandContext(execCtx, d.DockerBinary, args...)
	if len(req.Stdin) > 0 {
		cmd.Stdin = bytes.NewReader(req.Stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	runErr := cmd.Run()
	durationMS := max(1, time.Since(start).Milliseconds())

	if errors.Is(execCtx.Err(), context.DeadlineExceeded) {
		// Force-remove the container so timed-out processes never linger.
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = exec.CommandContext(cleanupCtx, d.DockerBinary, "rm", "-f", containerName).Run()
		cleanupCancel()
		return nil, fmt.Errorf("%w: container %s exceeded %s", ErrTimeout, containerName, timeout)
	}

	exitCode := 0
	if runErr != nil {
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			return nil, fmt.Errorf("docker execution error: %w (stderr=%s)", runErr, strings.TrimSpace(stderr.String()))
		}
	}

	return &ExecResult{
		ExitCode:   exitCode,
		Stdout:     stdout.String(),
		Stderr:     stderr.String(),
		DurationMS: durationMS,
		Driver:     d.Name(),
	}, nil
}

// Available reports whether the Docker daemon is reachable on this host.
func (d *DockerDriver) Available(ctx context.Context) bool {
	checkCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	out, err := exec.CommandContext(checkCtx, d.DockerBinary, "info", "--format", "{{.ServerVersion}}").Output()
	if err != nil {
		return false
	}
	return strings.TrimSpace(string(out)) != "" && strconv.Itoa(len(out)) != "0"
}
