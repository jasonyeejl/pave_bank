// Command worker runs the Temporal worker for bill workflows and activities.
//
// It also periodically reconciles OPEN bills with their workflows, so a bill
// whose workflow could not be started (e.g. Temporal was unavailable when the
// bill was created) or whose workflow failed is recovered automatically.
package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"encore.app/pave-bank-fees-api/internal/billstore"
	"encore.app/pave-bank-fees-api/internal/billtemporal"
	"encore.app/pave-bank-fees-api/internal/billworkflow"
	"encore.app/pave-bank-fees-api/internal/temporalconfig"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

const defaultReconcileInterval = 5 * time.Minute

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	config, err := temporalconfig.FromEnv()
	if err != nil {
		return err
	}
	interval, err := reconcileInterval(os.Getenv("RECONCILE_INTERVAL"))
	if err != nil {
		return err
	}

	connectCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	temporalClient, err := client.DialContext(connectCtx, client.Options{
		HostPort:  config.HostPort,
		Namespace: config.Namespace,
	})
	if err != nil {
		return fmt.Errorf("connect to Temporal: %w", err)
	}
	defer temporalClient.Close()

	store, err := billstore.OpenEnv()
	if err != nil {
		return fmt.Errorf("open bill store: %w", err)
	}
	defer func() { _ = store.Close() }()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if interval > 0 {
		go reconcileLoop(ctx, store, billtemporal.Workflows{Client: temporalClient, TaskQueue: config.TaskQueue}, interval)
	}

	workerInstance := worker.New(temporalClient, config.TaskQueue, worker.Options{})
	workerInstance.RegisterWorkflow(billworkflow.Run)
	// One shared store for all activity executions (and the reconcile loop).
	workerInstance.RegisterActivity(&billworkflow.Activities{Store: store})
	// worker.Run expects a <-chan interface{}; close it when ctx is cancelled.
	stopCh := make(chan interface{})
	go func() {
		<-ctx.Done()
		close(stopCh)
	}()
	if err := workerInstance.Run(stopCh); err != nil {
		return fmt.Errorf("run Temporal worker: %w", err)
	}
	return nil
}

// reconcileInterval parses RECONCILE_INTERVAL (a Go duration such as "5m").
// Empty uses the default; "0" disables reconciliation.
func reconcileInterval(value string) (time.Duration, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return defaultReconcileInterval, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("RECONCILE_INTERVAL must be a non-negative duration such as 5m: %q", value)
	}
	return d, nil
}

// reconcileLoop runs a reconciliation pass immediately and then every interval
// until ctx is cancelled.
func reconcileLoop(ctx context.Context, store *billstore.Store, starter billtemporal.Starter, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		passCtx, cancel := context.WithTimeout(ctx, interval)
		result, err := billtemporal.Reconcile(passCtx, store, starter, slog.Default())
		cancel()
		if err != nil {
			slog.Warn("reconcile pass finished with errors", "checked", result.Checked, "failed", result.Failed, "error", err)
		} else {
			slog.Info("reconcile pass finished", "checked", result.Checked)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
