package bills

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"testing"

	"encore.app/pave-bank-fees-api/internal/billstore"
)

// fakeWorkflows records Temporal interactions made by the handlers.
type fakeWorkflows struct {
	started   []string
	signalled []string
	startErr  error
	signalErr error
}

func (f *fakeWorkflows) Start(_ context.Context, bill *billstore.Bill) error {
	f.started = append(f.started, bill.ID)
	return f.startErr
}

func (f *fakeWorkflows) SignalClose(_ context.Context, workflowID string) error {
	f.signalled = append(f.signalled, workflowID)
	return f.signalErr
}

// useTestDeps points the handlers at a temporary database and a fake
// workflow service for the duration of the test.
func useTestDeps(t *testing.T) (*billstore.Store, *fakeWorkflows) {
	t.Helper()
	s, err := billstore.Open(filepath.Join(t.TempDir(), "api.db"))
	if err != nil {
		t.Fatal(err)
	}
	fake := &fakeWorkflows{}
	storeMu.Lock()
	prevStore := store
	store = s
	storeMu.Unlock()
	workflowsMu.Lock()
	prevWorkflows := workflows
	workflows = fake
	workflowsMu.Unlock()
	t.Cleanup(func() {
		storeMu.Lock()
		store = prevStore
		storeMu.Unlock()
		workflowsMu.Lock()
		workflows = prevWorkflows
		workflowsMu.Unlock()
		_ = s.Close()
	})
	return s, fake
}

func createRequest(key string) *CreateRequest {
	return &CreateRequest{
		CustomerID:     "customer-123",
		PeriodStart:    "2026-12-01T00:00:00Z",
		PeriodEnd:      "2027-01-01T00:00:00Z",
		Currency:       "USD",
		IdempotencyKey: key,
	}
}

func TestCreateStartsWorkflowAndReturns201(t *testing.T) {
	_, fake := useTestDeps(t)

	resp, err := Create(t.Context(), createRequest("k1"))
	if err != nil {
		t.Fatal(err)
	}
	if resp.HTTPStatus != http.StatusCreated || resp.Status != billstore.StatusOpen {
		t.Fatalf("response = %+v, want 201 OPEN", resp)
	}
	if resp.LineItems == nil {
		t.Error("line_items should render as [] not null")
	}
	if len(fake.started) != 1 || fake.started[0] != resp.ID {
		t.Fatalf("started = %v, want [%s]", fake.started, resp.ID)
	}
}

func TestCreateSucceedsWhenTemporalUnavailable(t *testing.T) {
	s, fake := useTestDeps(t)
	fake.startErr = errors.New("connection refused")

	// The bill is saved and returned; the worker's reconciliation starts the
	// workflow later, so the client must not retry (no duplicate bills).
	resp, err := Create(t.Context(), createRequest(""))
	if err != nil {
		t.Fatalf("Create() error = %v, want success despite Temporal outage", err)
	}
	if resp.HTTPStatus != http.StatusCreated || resp.Status != billstore.StatusOpen {
		t.Fatalf("response = %+v", resp)
	}
	if len(fake.started) != 1 {
		t.Fatalf("started = %v, want one start attempt", fake.started)
	}
	open, err := s.ListOpenBills(t.Context())
	if err != nil || len(open) != 1 || open[0].ID != resp.ID {
		t.Fatalf("open bills = %+v, %v; want the saved bill for reconciliation", open, err)
	}
}

func TestCreateTemporalMisconfiguredReturns500WithoutSaving(t *testing.T) {
	s, _ := useTestDeps(t)
	workflowsMu.Lock()
	workflows = nil // force getWorkflows to read the (missing) configuration
	workflowsMu.Unlock()
	t.Setenv("TEMPORAL_HOST", "")

	_, err := Create(t.Context(), createRequest("k-misconfigured"))
	assertAPIError(t, err, CodeTemporalConfigError, 500)
	open, err := s.ListOpenBills(t.Context())
	if err != nil || len(open) != 0 {
		t.Fatalf("open bills = %d, %v; want nothing persisted", len(open), err)
	}
}

func TestCreateRetryAfterCloseSkipsWorkflow(t *testing.T) {
	_, fake := useTestDeps(t)
	created, err := Create(t.Context(), createRequest("k-closed"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Close(t.Context(), created.ID); err != nil {
		t.Fatal(err)
	}

	retry, err := Create(t.Context(), createRequest("k-closed"))
	if err != nil {
		t.Fatal(err)
	}
	if retry.ID != created.ID || retry.Status != billstore.StatusClosed {
		t.Fatalf("retry = %+v", retry)
	}
	if len(fake.started) != 1 {
		t.Fatalf("started = %v, want workflow started only once", fake.started)
	}
}

func TestCreateValidationErrors(t *testing.T) {
	useTestDeps(t)
	bad := createRequest("")
	bad.Currency = "EUR"
	_, err := Create(t.Context(), bad)
	assertAPIError(t, err, CodeUnsupportedCurrency, 400)

	bad = createRequest("")
	bad.PeriodStart = "yesterday"
	_, err = Create(t.Context(), bad)
	assertAPIError(t, err, CodeInvalidBillingPeriod, 400)
}

func TestAddItemGetAndClose(t *testing.T) {
	_, fake := useTestDeps(t)
	bill, err := Create(t.Context(), createRequest(""))
	if err != nil {
		t.Fatal(err)
	}

	first, err := AddItem(t.Context(), bill.ID, &AddItemParams{Description: "fee", Amount: "2.50", Currency: "USD"})
	if err != nil {
		t.Fatal(err)
	}
	if first.HTTPStatus != http.StatusCreated || first.AmountMinorUnits != 250 || first.BillID != bill.ID {
		t.Fatalf("item = %+v", first)
	}
	if _, err := AddItem(t.Context(), bill.ID, &AddItemParams{Description: "fee 2", AmountMinorUnits: 100, Currency: "USD"}); err != nil {
		t.Fatal(err)
	}
	_, err = AddItem(t.Context(), bill.ID, &AddItemParams{Description: "x", Amount: "1.00", AmountMinorUnits: 100, Currency: "USD"})
	assertAPIError(t, err, CodeInvalidAmount, 400)

	got, err := Get(t.Context(), bill.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.HTTPStatus != http.StatusOK || len(got.LineItems) != 2 || got.TotalMinorUnits != 0 {
		t.Fatalf("open bill = %+v", got)
	}

	fake.signalErr = errors.New("temporal down") // must not fail the close
	closed, err := Close(t.Context(), bill.ID)
	if err != nil {
		t.Fatal(err)
	}
	if closed.HTTPStatus != http.StatusOK || closed.Status != billstore.StatusClosed || closed.TotalMinorUnits != 350 {
		t.Fatalf("closed = %+v", closed)
	}
	if len(fake.signalled) != 1 || fake.signalled[0] != bill.WorkflowID {
		t.Fatalf("signalled = %v", fake.signalled)
	}

	_, err = AddItem(t.Context(), bill.ID, &AddItemParams{Description: "late", AmountMinorUnits: 1, Currency: "USD"})
	assertAPIError(t, err, CodeBillAlreadyClosed, 409)
	_, err = Get(t.Context(), "missing")
	assertAPIError(t, err, CodeBillNotFound, 404)
}

func TestGetWorkflowsReportsConfigError(t *testing.T) {
	workflowsMu.Lock()
	prev := workflows
	workflows = nil
	workflowsMu.Unlock()
	t.Cleanup(func() {
		workflowsMu.Lock()
		workflows = prev
		workflowsMu.Unlock()
	})
	t.Setenv("TEMPORAL_HOST", "")

	if _, err := getWorkflows(); !errors.Is(err, errTemporalConfig) {
		t.Fatalf("getWorkflows() error = %v, want errTemporalConfig", err)
	}
	// Not cached: once configured, the next call succeeds without a restart.
	t.Setenv("TEMPORAL_HOST", "localhost:7233")
	t.Setenv("TEMPORAL_NAMESPACE", "default")
	t.Setenv("TEMPORAL_TASK_QUEUE", "q")
	if _, err := getWorkflows(); err != nil {
		t.Fatalf("getWorkflows() after config fix error = %v", err)
	}
}
