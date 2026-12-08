package billstore

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func testPeriod() (time.Time, time.Time) {
	start := time.Now().UTC().Truncate(time.Second)
	return start, start.Add(time.Hour)
}

func TestCreateAddRetryAndClose(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	start, end := testPeriod()
	bill, err := s.CreateBill(ctx, "customer-1", start, end, CurrencyUSD, "create-key")
	if err != nil {
		t.Fatal(err)
	}
	item, err := s.AddItem(ctx, bill.ID, "Processing fee", 250, CurrencyUSD, "txn-1", "item-key")
	if err != nil {
		t.Fatal(err)
	}
	retry, err := s.AddItem(ctx, bill.ID, "Processing fee", 250, CurrencyUSD, "txn-1", "item-key")
	if err != nil {
		t.Fatal(err)
	}
	if retry.ID != item.ID {
		t.Fatalf("retry ID = %q, want %q", retry.ID, item.ID)
	}
	closed, err := s.CloseBill(ctx, bill.ID)
	if err != nil {
		t.Fatal(err)
	}
	if closed.Status != StatusClosed || closed.TotalMinorUnits != 250 || len(closed.LineItems) != 1 {
		t.Fatalf("closed bill = %+v", closed)
	}
	again, err := s.CloseBill(ctx, bill.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !again.ClosedAt.Equal(*closed.ClosedAt) || again.TotalMinorUnits != closed.TotalMinorUnits {
		t.Fatalf("repeated close changed bill: first=%+v second=%+v", closed, again)
	}
	if _, err := s.AddItem(ctx, bill.ID, "late fee", 100, CurrencyUSD, "", ""); !errors.Is(err, ErrAlreadyClosed) {
		t.Fatalf("error = %v", err)
	}
}

func TestCreateBillRetryReturnsExistingBillWithItems(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	start, end := testPeriod()
	bill, err := s.CreateBill(ctx, "customer-1", start, end, CurrencyGEL, "key")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.AddItem(ctx, bill.ID, "fee", 100, CurrencyGEL, "", ""); err != nil {
		t.Fatal(err)
	}
	retry, err := s.CreateBill(ctx, "customer-1", start, end, "gel", "key")
	if err != nil {
		t.Fatal(err)
	}
	if retry.ID != bill.ID || len(retry.LineItems) != 1 {
		t.Fatalf("retry = %+v, want bill %s with 1 item", retry, bill.ID)
	}
}

func TestAddItemRetryWithoutSourceReference(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	start, end := testPeriod()
	bill, err := s.CreateBill(ctx, "customer-1", start, end, CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.AddItem(ctx, bill.ID, "fee", 100, CurrencyUSD, "", "no-source")
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.AddItem(ctx, bill.ID, "fee", 100, CurrencyUSD, "  ", "no-source")
	if err != nil {
		t.Fatalf("retry error = %v", err)
	}
	if first.ID != second.ID {
		t.Fatalf("retry ID = %q, want %q", second.ID, first.ID)
	}
	if _, err := s.AddItem(ctx, bill.ID, "fee", 100, CurrencyUSD, "txn-2", "no-source"); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("conflicting retry error = %v, want ErrIdempotencyConflict", err)
	}
}

func TestIdempotencyConflictAndValidation(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	start, end := testPeriod()
	if _, err := s.CreateBill(ctx, "customer-1", start, end, CurrencyGEL, "same-key"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateBill(ctx, "customer-2", start, end, CurrencyGEL, "same-key"); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("error = %v", err)
	}
	bill, err := s.CreateBill(ctx, "customer-1", start, end, CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name string
		err  error
		want error
	}{
		{"currency mismatch", addErr(ctx, s, bill.ID, "fee", 100, CurrencyGEL), ErrCurrencyMismatch},
		{"zero amount", addErr(ctx, s, bill.ID, "fee", 0, CurrencyUSD), ErrInvalidAmount},
		{"unsupported currency", addErr(ctx, s, bill.ID, "fee", 100, "EUR"), ErrUnsupportedCurrency},
		{"missing description", addErr(ctx, s, bill.ID, " ", 100, CurrencyUSD), ErrInvalidInput},
		{"missing bill id", addErr(ctx, s, "", "fee", 100, CurrencyUSD), ErrInvalidInput},
		{"unknown bill", addErr(ctx, s, "missing", "fee", 100, CurrencyUSD), ErrNotFound},
	}
	for _, tt := range tests {
		if !errors.Is(tt.err, tt.want) {
			t.Errorf("%s: error = %v, want %v", tt.name, tt.err, tt.want)
		}
	}

	if _, err := s.CreateBill(ctx, "", start, end, CurrencyUSD, ""); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("missing customer: error = %v", err)
	}
	if _, err := s.CreateBill(ctx, "c", end, start, CurrencyUSD, ""); !errors.Is(err, ErrInvalidPeriod) {
		t.Errorf("inverted period: error = %v", err)
	}
	if _, err := s.GetBill(ctx, ""); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("GetBill empty id: error = %v", err)
	}
	if _, err := s.CloseBill(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("CloseBill unknown: error = %v", err)
	}
}

func addErr(ctx context.Context, s *Store, billID, desc string, amount int64, currency string) error {
	_, err := s.AddItem(ctx, billID, desc, amount, currency, "", "")
	return err
}

func TestConcurrentCreateWithSameIdempotencyKey(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	start, end := testPeriod()

	const workers = 10
	ids := make([]string, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			bill, err := s.CreateBill(ctx, "customer-1", start, end, CurrencyUSD, "concurrent-key")
			errs[i] = err
			if err == nil {
				ids[i] = bill.ID
			}
		})
	}
	wg.Wait()

	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d error = %v", i, errs[i])
		}
		if ids[i] != ids[0] {
			t.Fatalf("worker %d bill ID = %q, want %q", i, ids[i], ids[0])
		}
	}
}

func TestConcurrentAddAndClosePreserveInvariant(t *testing.T) {
	ctx := t.Context()
	for range 20 {
		s := testStore(t)
		start, end := testPeriod()
		bill, err := s.CreateBill(ctx, "customer-race", start, end, CurrencyUSD, "")
		if err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		var addErr, closeErr error
		wg.Go(func() { _, addErr = s.AddItem(ctx, bill.ID, "race fee", 100, CurrencyUSD, "race", "") })
		wg.Go(func() { _, closeErr = s.CloseBill(ctx, bill.ID) })
		wg.Wait()

		if closeErr != nil {
			t.Fatalf("unexpected close error: %v", closeErr)
		}
		closed, err := s.GetBill(ctx, bill.ID)
		if err != nil {
			t.Fatal(err)
		}
		if closed.Status != StatusClosed {
			t.Fatalf("status = %q, want CLOSED", closed.Status)
		}
		switch {
		case addErr == nil:
			// Item was accepted before closure: it must be included in the total.
			if len(closed.LineItems) != 1 || closed.TotalMinorUnits != 100 {
				t.Fatalf("accepted item missing from closed bill: %+v", closed)
			}
		case errors.Is(addErr, ErrAlreadyClosed):
			if len(closed.LineItems) != 0 || closed.TotalMinorUnits != 0 {
				t.Fatalf("rejected item present on closed bill: %+v", closed)
			}
		default:
			t.Fatalf("unexpected add error: %v", addErr)
		}
	}
}

func TestCloseRejectsOverflowingTotal(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	start, end := testPeriod()
	bill, err := s.CreateBill(ctx, "customer-overflow", start, end, CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.AddItem(ctx, bill.ID, "first", math.MaxInt64, CurrencyUSD, "", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AddItem(ctx, bill.ID, "second", 1, CurrencyUSD, "", ""); !errors.Is(err, ErrTotalOverflow) {
		t.Fatalf("AddItem() error = %v, want ErrTotalOverflow (overflow must be rejected at accrual)", err)
	}
	// Defense in depth: even if an overflowing item reached the database
	// directly, closing must refuse rather than wrap around.
	if _, err := s.db.ExecContext(ctx,
		`INSERT INTO line_items(id,bill_id,description,amount_minor_units,currency,created_at) VALUES('direct',?,'second',1,'USD',?)`,
		bill.ID, formatTime(time.Now())); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CloseBill(ctx, bill.ID); !errors.Is(err, ErrTotalOverflow) {
		t.Fatalf("CloseBill() error = %v, want ErrTotalOverflow", err)
	}
	bill, err = s.GetBill(ctx, bill.ID)
	if err != nil {
		t.Fatal(err)
	}
	if bill.Status != StatusOpen {
		t.Fatalf("overflow closure changed bill status to %q", bill.Status)
	}
}

func TestSchemaRejectsNonPositiveAmounts(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	start, end := testPeriod()
	bill, err := s.CreateBill(ctx, "customer-1", start, end, CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.db.ExecContext(ctx,
		`INSERT INTO line_items(id,bill_id,description,amount_minor_units,currency,created_at) VALUES('x',?,'bad',-5,'USD',?)`,
		bill.ID, formatTime(time.Now()))
	if err == nil {
		t.Fatal("insert of negative amount succeeded, want CHECK constraint failure")
	}
}

func TestGetBillReportsCorruptTimestamp(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	start, end := testPeriod()
	bill, err := s.CreateBill(ctx, "customer-1", start, end, CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE bills SET created_at='not-a-time' WHERE id=?`, bill.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetBill(ctx, bill.ID); err == nil {
		t.Fatal("GetBill() error = nil, want timestamp parse error")
	}
}
