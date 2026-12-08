// Command workflow-smoke starts a bill workflow without a period end and
// verifies that a running worker executes it.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"encore.app/pave-bank-fees-api/internal/billstore"
	"encore.app/pave-bank-fees-api/internal/billworkflow"
	"encore.app/pave-bank-fees-api/internal/temporalconfig"
	"go.temporal.io/sdk/client"
)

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
	connectCtx, cancelConnect := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelConnect()
	temporalClient, err := client.DialContext(connectCtx, client.Options{
		HostPort:  config.HostPort,
		Namespace: config.Namespace,
	})
	if err != nil {
		return fmt.Errorf("connect to Temporal: %w", err)
	}
	defer temporalClient.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := temporalClient.CheckHealth(ctx, &client.CheckHealthRequest{}); err != nil {
		return fmt.Errorf("check Temporal health: %w", err)
	}

	runID, err := newRunID()
	if err != nil {
		return fmt.Errorf("create workflow ID: %w", err)
	}
	billID := "smoke-" + runID
	workflowRun, err := temporalClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        billstore.WorkflowID(billID),
		TaskQueue: config.TaskQueue,
	}, billworkflow.Run, billworkflow.Input{BillID: billID})
	if err != nil {
		return fmt.Errorf("start bill workflow: %w", err)
	}
	var result billworkflow.Result
	if err := workflowRun.Get(ctx, &result); err != nil {
		return fmt.Errorf("wait for bill workflow: %w", err)
	}
	return json.NewEncoder(log.Writer()).Encode(result)
}

func newRunID() (string, error) {
	randomBytes := make([]byte, 8)
	if _, err := rand.Read(randomBytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(randomBytes), nil
}
