package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"connectrpc.com/connect"
	duragentv1 "github.com/joycepoint-dev/duragent/kernel/gen/duragent/v1"
	"github.com/joycepoint-dev/duragent/kernel/gen/duragent/v1/duragentv1connect"
)

const cliVersion = "0.1.0-scaffold"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "version":
		fmt.Printf("duragentctl %s\n", cliVersion)
	case "health":
		fs := flag.NewFlagSet("health", flag.ExitOnError)
		kernelURL := fs.String("kernel", envOrDefault("DURAGENT_KERNEL_URL", "http://localhost:8080"), "Duragent kernel base URL")
		_ = fs.Parse(os.Args[2:])

		client := duragentv1connect.NewDuragentServiceClient(&http.Client{Timeout: 5 * time.Second}, *kernelURL)
		resp, err := client.HealthCheck(context.Background(), connect.NewRequest(&duragentv1.HealthCheckRequest{}))
		if err != nil {
			fmt.Fprintf(os.Stderr, "health check failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("status=%s version=%s\n", resp.Msg.Status, resp.Msg.Version)
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", os.Args[1])
		usage()
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "Usage: duragentctl <version|health> [flags]")
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
