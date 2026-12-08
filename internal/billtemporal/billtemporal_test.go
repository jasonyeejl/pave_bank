package billtemporal

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"encore.app/pave-bank-fees-api/internal/billstore"
	"encore.app/pave-bank-fees-api/internal/billworkflow"
	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/mocks"
)

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

func testBill(id, status string) billstore.Bill {
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	return billstore.Bill{
		ID: id, Status: status, WorkflowID: billstore.WorkflowID(id),
		PeriodStart: start, PeriodEnd: start.AddDate(0, 1, 0),
	}
}

func TestNeedsWorkflow(t *testing.T) {
	open, closed := testBill("a", billstore.StatusOpen), testBill("b", billstore.StatusClosed)
	if !NeedsWorkflow(&open) {
		t.Error("open bill should need a workflow")
	}
	if NeedsWorkflow(&closed) {
		t.Error("closed bill should not need a workflow")
	}
}

func TestStartOptions(t *testing.T) {
	bill := testBill("abc", billstore.StatusOpen)
	opts := StartOptions(&bill, "fees-task-queue")
	if opts.ID != "bill-abc" || opts.TaskQueue != "fees-task-queue" {
		t.Fatalf("options = %+v", opts)
	}
	if opts.WorkflowIDReusePolicy != enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY {
		t.Fatalf("reuse policy = %v", opts.WorkflowIDReusePolicy)
	}
}

func TestStartPassesBillInput(t *testing.T) {
	bill := testBill("abc", billstore.StatusOpen)
	c := mocks.NewClient(t)
	c.On("ExecuteWorkflow", mock.Anything, StartOptions(&bill, "q"), mock.Anything,
		billworkflow.Input{BillID: "abc", PeriodStart: bill.PeriodStart, PeriodEnd: bill.PeriodEnd}).
		Return(&mocks.WorkflowRun{}, nil).Once()

	if err := (Workflows{Client: c, TaskQueue: "q"}).Start(t.Context(), &bill); err != nil {
		t.Fatal(err)
	}
}

func TestStartTreatsAlreadyStartedAsSuccess(t *testing.T) {
	bill := testBill("abc", billstore.StatusOpen)
	c := mocks.NewClient(t)
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil, serviceerror.NewWorkflowExecutionAlreadyStarted("exists", "", "")).Once()

	if err := (Workflows{Client: c, TaskQueue: "q"}).Start(t.Context(), &bill); err != nil {
		t.Fatalf("Start() error = %v, want nil", err)
	}
}

func TestStartReturnsOtherErrors(t *testing.T) {
	bill := testBill("abc", billstore.StatusOpen)
	c := mocks.NewClient(t)
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil, errors.New("connection refused")).Once()

	if err := (Workflows{Client: c, TaskQueue: "q"}).Start(t.Context(), &bill); err == nil {
		t.Fatal("Start() error = nil, want error")
	}
}

func TestSignalClose(t *testing.T) {
	c := mocks.NewClient(t)
	c.On("SignalWorkflow", mock.Anything, "bill-abc", "", billworkflow.CloseSignalName, nil).Return(nil).Once()

	if err := (Workflows{Client: c}).SignalClose(t.Context(), "bill-abc"); err != nil {
		t.Fatal(err)
	}
}

type fakeLister struct {
	bills []billstore.Bill
	err   error
}

func (f fakeLister) ListOpenBills(context.Context) ([]billstore.Bill, error) { return f.bills, f.err }

type fakeStarter struct {
	started []string
	failIDs map[string]bool
}

func (f *fakeStarter) Start(_ context.Context, bill *billstore.Bill) error {
	f.started = append(f.started, bill.ID)
	if f.failIDs[bill.ID] {
		return errors.New("temporal down")
	}
	return nil
}

func TestReconcileStartsEveryOpenBillAndContinuesOnFailure(t *testing.T) {
	lister := fakeLister{bills: []billstore.Bill{
		testBill("a", billstore.StatusOpen), testBill("b", billstore.StatusOpen), testBill("c", billstore.StatusOpen),
	}}
	starter := &fakeStarter{failIDs: map[string]bool{"b": true}}

	result, err := Reconcile(t.Context(), lister, starter, discardLogger)
	if err == nil {
		t.Fatal("Reconcile() error = nil, want joined failure")
	}
	if result.Checked != 3 || result.Failed != 1 {
		t.Fatalf("result = %+v, want Checked=3 Failed=1", result)
	}
	if len(starter.started) != 3 {
		t.Fatalf("started = %v, want all three bills attempted", starter.started)
	}
}

func TestReconcileListError(t *testing.T) {
	if _, err := Reconcile(t.Context(), fakeLister{err: errors.New("db locked")}, &fakeStarter{}, discardLogger); err == nil {
		t.Fatal("Reconcile() error = nil, want list error")
	}
}

func TestReconcileWithStoreSkipsClosedBills(t *testing.T) {
	store, err := billstore.Open(t.TempDir() + "/reconcile.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ctx := t.Context()
	start := time.Now().UTC().Truncate(time.Second)
	open, err := store.CreateBill(ctx, "c1", start, start.Add(time.Hour), billstore.CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}
	closed, err := store.CreateBill(ctx, "c2", start, start.Add(time.Hour), billstore.CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CloseBill(ctx, closed.ID); err != nil {
		t.Fatal(err)
	}

	starter := &fakeStarter{}
	result, err := Reconcile(ctx, store, starter, discardLogger)
	if err != nil {
		t.Fatal(err)
	}
	if result.Checked != 1 || len(starter.started) != 1 || starter.started[0] != open.ID {
		t.Fatalf("result = %+v started = %v, want only open bill %s", result, starter.started, open.ID)
	}
}
