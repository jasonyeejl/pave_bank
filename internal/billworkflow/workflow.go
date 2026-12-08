// Package billworkflow coordinates bill lifecycle execution in Temporal.
//
// The workflow waits for the billing period to end (or a manual close signal)
// and then runs FinalizeBillActivity. SQLite remains the authoritative record;
// finalization is idempotent so manual close and timer-driven close converge.
package billworkflow

import (
	"context"
	"errors"
	"time"

	"encore.app/pave-bank-fees-api/internal/billstore"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// CloseSignalName is the Temporal signal that triggers immediate finalization.
const CloseSignalName = "close-bill"

// StatusWorkflowExecuted is returned when the workflow runs without a period
// end (used by the smoke test) and therefore performs no finalization.
const StatusWorkflowExecuted = "WORKFLOW_EXECUTED"

var errBillIDRequired = errors.New("bill ID is required")

// Input starts a bill workflow. PeriodStart is informational (visible in
// workflow history); PeriodEnd drives the finalization timer.
type Input struct {
	BillID      string
	PeriodStart time.Time
	PeriodEnd   time.Time
}

// Result is the workflow outcome.
type Result struct {
	BillID string
	Status string
}

// CloseInput is the FinalizeBillActivity argument.
type CloseInput struct{ BillID string }

// Run waits for the period-end timer or a close signal, then finalizes the bill.
func Run(ctx workflow.Context, input Input) (Result, error) {
	if input.BillID == "" {
		return Result{}, errBillIDRequired
	}
	if input.PeriodEnd.IsZero() {
		return Result{BillID: input.BillID, Status: StatusWorkflowExecuted}, nil
	}

	closeCh := workflow.GetSignalChannel(ctx, CloseSignalName)
	if delay := input.PeriodEnd.Sub(workflow.Now(ctx)); delay > 0 {
		timer := workflow.NewTimer(ctx, delay)
		selector := workflow.NewSelector(ctx)
		selector.AddReceive(closeCh, func(c workflow.ReceiveChannel, _ bool) { c.Receive(ctx, nil) })
		selector.AddFuture(timer, func(workflow.Future) {})
		selector.Select(ctx)
	}

	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 5},
	})
	var bill billstore.Bill
	// A nil *Activities is enough to reference the method: Temporal resolves the
	// activity by name ("FinalizeBillActivity") on the worker's registered instance.
	var activities *Activities
	if err := workflow.ExecuteActivity(activityCtx, activities.FinalizeBillActivity, CloseInput{BillID: input.BillID}).Get(activityCtx, &bill); err != nil {
		return Result{}, err
	}
	return Result{BillID: input.BillID, Status: bill.Status}, nil
}

// Activities holds dependencies shared by all activity executions on a worker.
// Register one instance with worker.RegisterActivity(&Activities{Store: s}).
type Activities struct {
	Store *billstore.Store
}

// FinalizeBillActivity closes the bill in SQLite. It is safe to retry: closing
// an already-closed bill returns the stored result unchanged. Errors that can
// never succeed on retry (unknown bill, invalid input, overflowing total) are
// returned as non-retryable so the workflow fails fast instead of retrying.
func (a *Activities) FinalizeBillActivity(ctx context.Context, input CloseInput) (*billstore.Bill, error) {
	if input.BillID == "" {
		return nil, temporal.NewNonRetryableApplicationError(errBillIDRequired.Error(), "InvalidInput", errBillIDRequired)
	}
	bill, err := a.Store.CloseBill(ctx, input.BillID)
	if err != nil {
		if isPermanent(err) {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), "PermanentFinalizeError", err)
		}
		return nil, err
	}
	return bill, nil
}

func isPermanent(err error) bool {
	return errors.Is(err, billstore.ErrNotFound) ||
		errors.Is(err, billstore.ErrInvalidInput) ||
		errors.Is(err, billstore.ErrTotalOverflow)
}
