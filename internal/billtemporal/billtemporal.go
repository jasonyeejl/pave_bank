// Package billtemporal starts, signals, and reconciles bill lifecycle
// workflows. It is shared by the Encore API (bills service) and the worker.
package billtemporal

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"encore.app/pave-bank-fees-api/internal/billstore"
	"encore.app/pave-bank-fees-api/internal/billworkflow"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
)

// Workflows starts and signals bill workflows on a task queue.
type Workflows struct {
	Client    client.Client
	TaskQueue string
}

// Start starts the bill's lifecycle workflow. It is idempotent: if the
// workflow is running or already completed successfully, the existing run is
// reused (see StartOptions). Callers should skip CLOSED bills (NeedsWorkflow).
func (w Workflows) Start(ctx context.Context, bill *billstore.Bill) error {
	_, err := w.Client.ExecuteWorkflow(ctx, StartOptions(bill, w.TaskQueue), billworkflow.Run,
		billworkflow.Input{BillID: bill.ID, PeriodStart: bill.PeriodStart, PeriodEnd: bill.PeriodEnd})
	// The SDK returns the existing run instead of an error by default; the
	// explicit check keeps this correct if WorkflowExecutionErrorWhenAlreadyStarted is enabled.
	if err != nil && !temporal.IsWorkflowExecutionAlreadyStartedError(err) {
		return fmt.Errorf("start workflow %s: %w", bill.WorkflowID, err)
	}
	return nil
}

// SignalClose asks the bill's workflow to finalize immediately.
func (w Workflows) SignalClose(ctx context.Context, workflowID string) error {
	return w.Client.SignalWorkflow(ctx, workflowID, "", billworkflow.CloseSignalName, nil)
}

// NeedsWorkflow reports whether a bill still needs a lifecycle workflow.
// SQLite is authoritative: once a bill is CLOSED there is nothing to finalize.
func NeedsWorkflow(bill *billstore.Bill) bool {
	return bill.Status != billstore.StatusClosed
}

// StartOptions uses the deterministic bill-<id> workflow ID. The reuse policy
// rejects restarting a workflow that already completed successfully, but
// allows restarting one that failed, timed out, or was terminated, so an OPEN
// bill whose workflow died can be recovered.
func StartOptions(bill *billstore.Bill, taskQueue string) client.StartWorkflowOptions {
	return client.StartWorkflowOptions{
		ID:                    bill.WorkflowID,
		TaskQueue:             taskQueue,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
	}
}

// OpenBillLister lists bills that are still OPEN.
type OpenBillLister interface {
	ListOpenBills(ctx context.Context) ([]billstore.Bill, error)
}

// Starter starts the workflow for one bill.
type Starter interface {
	Start(ctx context.Context, bill *billstore.Bill) error
}

// ReconcileResult summarizes one reconciliation pass.
type ReconcileResult struct {
	Checked int
	Failed  int
}

// Reconcile ensures every OPEN bill has a workflow. Because Start is
// idempotent, running workflows are left untouched and only bills whose
// workflow was never started (e.g. Temporal was down during creation) or has
// failed are (re)started. A failure for one bill does not stop the pass.
func Reconcile(ctx context.Context, bills OpenBillLister, starter Starter, logger *slog.Logger) (ReconcileResult, error) {
	open, err := bills.ListOpenBills(ctx)
	if err != nil {
		return ReconcileResult{}, fmt.Errorf("list open bills: %w", err)
	}
	var result ReconcileResult
	var errs []error
	for i := range open {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		result.Checked++
		if err := starter.Start(ctx, &open[i]); err != nil {
			result.Failed++
			errs = append(errs, err)
			logger.WarnContext(ctx, "reconcile: workflow start failed", "bill_id", open[i].ID, "error", err)
		}
	}
	return result, errors.Join(errs...)
}
