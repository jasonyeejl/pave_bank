package billworkflow

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"encore.app/pave-bank-fees-api/internal/billstore"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

func TestRun(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(Run, Input{BillID: "bill-test"})

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	var result Result
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatalf("GetWorkflowResult() error = %v", err)
	}
	if result.BillID != "bill-test" || result.Status != "WORKFLOW_EXECUTED" {
		t.Fatalf("workflow result = %+v, unexpected result", result)
	}
}

func TestRunRequiresBillID(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(Run, Input{})

	if err := env.GetWorkflowError(); err == nil {
		t.Fatal("workflow error = nil, want missing bill ID error")
	}
}

func TestRunWithCloseSignal(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(ctx context.Context, input CloseInput) (*billstore.Bill, error) {
		return &billstore.Bill{ID: input.BillID, Status: "CLOSED"}, nil
	}, activity.RegisterOptions{Name: "FinalizeBillActivity"})
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(CloseSignalName, nil) }, time.Second)
	env.ExecuteWorkflow(Run, Input{BillID: "bill-signal", PeriodEnd: time.Now().Add(time.Hour)})

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	var result Result
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatal(err)
	}
	if result.Status != "CLOSED" {
		t.Fatalf("result = %+v", result)
	}
}

func TestRunWithPeriodEndTimer(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(func(ctx context.Context, input CloseInput) (*billstore.Bill, error) {
		return &billstore.Bill{ID: input.BillID, Status: "CLOSED"}, nil
	}, activity.RegisterOptions{Name: "FinalizeBillActivity"})
	env.ExecuteWorkflow(Run, Input{BillID: "bill-timer", PeriodEnd: time.Now().Add(time.Second)})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	var result Result
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatal(err)
	}
	if result.Status != "CLOSED" {
		t.Fatalf("result = %+v", result)
	}
}

func TestRunRetriesFinalizationActivity(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	attempts := 0
	env.RegisterActivityWithOptions(func(ctx context.Context, input CloseInput) (*billstore.Bill, error) {
		attempts++
		if attempts == 1 {
			return nil, fmt.Errorf("transient failure")
		}
		return &billstore.Bill{ID: input.BillID, Status: "CLOSED"}, nil
	}, activity.RegisterOptions{Name: "FinalizeBillActivity"})
	env.ExecuteWorkflow(Run, Input{BillID: "bill-retry", PeriodEnd: time.Now().Add(-time.Second)})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	if attempts != 2 {
		t.Fatalf("activity attempts = %d, want 2", attempts)
	}
}

func TestFinalizeBillActivityIsIdempotent(t *testing.T) {
	store, err := billstore.Open(filepath.Join(t.TempDir(), "workflow.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	start := time.Now().UTC().Truncate(time.Second)
	bill, err := store.CreateBill(t.Context(), "customer", start, start.Add(time.Hour), billstore.CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}

	activities := &Activities{Store: store}
	first, err := activities.FinalizeBillActivity(context.Background(), CloseInput{BillID: bill.ID})
	if err != nil {
		t.Fatal(err)
	}
	second, err := activities.FinalizeBillActivity(context.Background(), CloseInput{BillID: bill.ID})
	if err != nil {
		t.Fatal(err)
	}
	if first.Status != "CLOSED" || second.Status != "CLOSED" || first.TotalMinorUnits != second.TotalMinorUnits ||
		!first.ClosedAt.Equal(*second.ClosedAt) {
		t.Fatalf("results differ: first=%+v second=%+v", first, second)
	}
}

func TestFinalizeBillActivityPermanentErrorsAreNonRetryable(t *testing.T) {
	store, err := billstore.Open(filepath.Join(t.TempDir(), "workflow.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	activities := &Activities{Store: store}

	for name, input := range map[string]CloseInput{"unknown bill": {BillID: "missing"}, "empty id": {}} {
		_, err := activities.FinalizeBillActivity(context.Background(), input)
		var appErr *temporal.ApplicationError
		if !errors.As(err, &appErr) || !appErr.NonRetryable() {
			t.Errorf("%s: error = %v, want non-retryable ApplicationError", name, err)
		}
	}
}

func TestRunFailsFastOnNonRetryableActivityError(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	attempts := 0
	env.RegisterActivityWithOptions(func(ctx context.Context, input CloseInput) (*billstore.Bill, error) {
		attempts++
		return nil, temporal.NewNonRetryableApplicationError("bill not found", "PermanentFinalizeError", billstore.ErrNotFound)
	}, activity.RegisterOptions{Name: "FinalizeBillActivity"})
	env.ExecuteWorkflow(Run, Input{BillID: "bill-missing", PeriodEnd: time.Now().Add(-time.Second)})
	if err := env.GetWorkflowError(); err == nil {
		t.Fatal("workflow error = nil, want failure")
	}
	if attempts != 1 {
		t.Fatalf("activity attempts = %d, want 1 (no retries for permanent errors)", attempts)
	}
}

func TestRunTimerAndCloseSignalRace(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	activityCalls := 0
	env.RegisterActivityWithOptions(func(ctx context.Context, input CloseInput) (*billstore.Bill, error) {
		activityCalls++
		return &billstore.Bill{ID: input.BillID, Status: "CLOSED"}, nil
	}, activity.RegisterOptions{Name: "FinalizeBillActivity"})
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(CloseSignalName, nil) }, time.Second)
	env.ExecuteWorkflow(Run, Input{BillID: "bill-race", PeriodEnd: time.Now().Add(time.Second)})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error = %v", err)
	}
	var result Result
	if err := env.GetWorkflowResult(&result); err != nil {
		t.Fatal(err)
	}
	if result.Status != "CLOSED" {
		t.Fatalf("result = %+v", result)
	}
	if activityCalls != 1 {
		t.Fatalf("finalization activity calls = %d, want 1", activityCalls)
	}
}
