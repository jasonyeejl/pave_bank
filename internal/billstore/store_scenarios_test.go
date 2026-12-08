package billstore

import (
	"errors"
	"testing"
)

// Scenarios from the README "Recommended test scenarios" not covered elsewhere.

func TestCloseSumsMultipleItemsInGEL(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	start, end := testPeriod()
	bill, err := s.CreateBill(ctx, "customer-gel", start, end, CurrencyGEL, "")
	if err != nil {
		t.Fatal(err)
	}
	amounts := []int64{1050, 2500, 99}
	for i, amount := range amounts {
		if _, err := s.AddItem(ctx, bill.ID, "fee", amount, CurrencyGEL, "", string(rune('a'+i))); err != nil {
			t.Fatal(err)
		}
	}
	closed, err := s.CloseBill(ctx, bill.ID)
	if err != nil {
		t.Fatal(err)
	}
	var sum int64
	for _, item := range closed.LineItems {
		sum += item.AmountMinorUnits
	}
	if closed.TotalMinorUnits != 3649 || sum != closed.TotalMinorUnits || len(closed.LineItems) != len(amounts) {
		t.Fatalf("closed = %+v, want total 3649 equal to sum of %d items", closed, len(amounts))
	}
	if closed.Currency != CurrencyGEL || closed.ClosedAt == nil {
		t.Fatalf("closed = %+v", closed)
	}
}

func TestCloseEmptyBill(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	start, end := testPeriod()
	bill, err := s.CreateBill(ctx, "customer-empty", start, end, CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}
	closed, err := s.CloseBill(ctx, bill.ID)
	if err != nil {
		t.Fatal(err)
	}
	if closed.Status != StatusClosed || closed.TotalMinorUnits != 0 || len(closed.LineItems) != 0 {
		t.Fatalf("closed = %+v", closed)
	}
}

func TestCreateRejectsUnsupportedCurrency(t *testing.T) {
	s := testStore(t)
	start, end := testPeriod()
	if _, err := s.CreateBill(t.Context(), "c", start, end, "EUR", ""); !errors.Is(err, ErrUnsupportedCurrency) {
		t.Fatalf("error = %v, want ErrUnsupportedCurrency", err)
	}
}

func TestListOpenBills(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	start, end := testPeriod()
	open, err := s.CreateBill(ctx, "c1", start, end, CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}
	toClose, err := s.CreateBill(ctx, "c2", start, end, CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.CloseBill(ctx, toClose.ID); err != nil {
		t.Fatal(err)
	}
	bills, err := s.ListOpenBills(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(bills) != 1 || bills[0].ID != open.ID || bills[0].WorkflowID != open.WorkflowID || !bills[0].PeriodEnd.Equal(end) {
		t.Fatalf("open bills = %+v, want only %s", bills, open.ID)
	}
}
