package bills

import (
	"errors"
	"fmt"
	"testing"

	"encore.app/pave-bank-fees-api/internal/billstore"
	"encore.dev/beta/errs"
)

func TestParseMinorUnits(t *testing.T) {
	tests := map[string]int64{
		"10.50":                1050,
		"25":                   2500,
		"0.99":                 99,
		"100.01":               10001,
		"1.5":                  150,
		" 7.25 ":               725,
		"92233720368547758.07": 9223372036854775807,
	}
	for value, want := range tests {
		got, err := parseMinorUnits(value)
		if err != nil {
			t.Errorf("parseMinorUnits(%q) error = %v", value, err)
			continue
		}
		if got != want {
			t.Errorf("parseMinorUnits(%q) = %d, want %d", value, got, want)
		}
	}
}

func TestParseMinorUnitsRejectsInvalidValues(t *testing.T) {
	for _, value := range []string{
		"", "-1.00", "1.001", "1.2.3", "abc",
		"+1", "1.", ".5", "1 .5", "1.+5", "1e2", "1,00",
		"92233720368547758.08", "99999999999999999999",
	} {
		if got, err := parseMinorUnits(value); err == nil {
			t.Errorf("parseMinorUnits(%q) = %d, want error", value, got)
		}
	}
}

func TestResolveAmount(t *testing.T) {
	if got, err := resolveAmount(&AddItemParams{AmountMinorUnits: 250}); err != nil || got != 250 {
		t.Errorf("minor units only: got %d, %v", got, err)
	}
	if got, err := resolveAmount(&AddItemParams{Amount: "2.50"}); err != nil || got != 250 {
		t.Errorf("decimal only: got %d, %v", got, err)
	}
	if _, err := resolveAmount(&AddItemParams{Amount: "2.50", AmountMinorUnits: 250}); err == nil {
		t.Error("both fields: error = nil, want error")
	}
}

func TestMapError(t *testing.T) {
	tests := []struct {
		err    error
		code   string
		status int
	}{
		{fmt.Errorf("%w: x", billstore.ErrInvalidInput), CodeInvalidRequest, 400},
		{billstore.ErrNotFound, CodeBillNotFound, 404},
		{billstore.ErrAlreadyClosed, CodeBillAlreadyClosed, 409},
		{billstore.ErrInvalidPeriod, CodeInvalidBillingPeriod, 400},
		{billstore.ErrUnsupportedCurrency, CodeUnsupportedCurrency, 400},
		{billstore.ErrCurrencyMismatch, CodeCurrencyMismatch, 400},
		{billstore.ErrInvalidAmount, CodeInvalidAmount, 400},
		{billstore.ErrIdempotencyConflict, CodeIdempotencyConflict, 409},
		{billstore.ErrTotalOverflow, CodeBillTotalOverflow, 400},
		{errors.New("disk full"), CodePersistenceError, 500},
	}
	for _, tt := range tests {
		assertAPIError(t, mapError(t.Context(), tt.err), tt.code, tt.status)
	}
}

// assertAPIError inspects the *errs.Error fields directly. It must not call
// Error() or Unwrap(): those are stubs that panic outside the Encore runtime.
func assertAPIError(t *testing.T, err error, wantCode string, wantStatus int) {
	t.Helper()
	var apiErr *errs.Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("error %T is not *errs.Error", err)
	}
	if got := apiErr.Code.HTTPStatus(); got != wantStatus {
		t.Errorf("%s: HTTP status = %d, want %d", wantCode, got, wantStatus)
	}
	details, ok := apiErr.Details.(ErrorDetails)
	if !ok || details.Code != wantCode {
		t.Errorf("details = %#v, want code %q", apiErr.Details, wantCode)
	}
	if apiErr.Message == "" {
		t.Errorf("%s: empty message", wantCode)
	}
}
