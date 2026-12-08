package bills

import (
	"context"
	"errors"
	"log/slog"

	"encore.app/pave-bank-fees-api/internal/billstore"
	"encore.dev/beta/errs"
)

// Domain error codes returned in the "details.code" field of error responses.
// They are stable and intended for programmatic handling by API clients.
const (
	CodeInvalidRequest       = "INVALID_REQUEST"
	CodeBillNotFound         = "BILL_NOT_FOUND"
	CodeBillAlreadyClosed    = "BILL_ALREADY_CLOSED"
	CodeInvalidBillingPeriod = "INVALID_BILLING_PERIOD"
	CodeUnsupportedCurrency  = "UNSUPPORTED_CURRENCY"
	CodeCurrencyMismatch     = "CURRENCY_MISMATCH"
	CodeInvalidAmount        = "INVALID_AMOUNT"
	CodeIdempotencyConflict  = "IDEMPOTENCY_CONFLICT"
	CodeBillTotalOverflow    = "BILL_TOTAL_OVERFLOW"
	CodePersistenceError     = "PERSISTENCE_ERROR"
	CodeTemporalConfigError  = "TEMPORAL_CONFIGURATION_ERROR"
)

// ErrorDetails carries the domain error code alongside Encore's generic code.
//
// Example response body:
//
//	{"code":"aborted","message":"bill is already closed","details":{"code":"BILL_ALREADY_CLOSED"}}
type ErrorDetails struct {
	Code string `json:"code"`
}

// ErrDetails marks ErrorDetails as an Encore error details type.
func (ErrorDetails) ErrDetails() {}

// domainErrors maps billstore sentinel errors to their HTTP-facing code.
// Order matters only if errors wrap each other; billstore sentinels do not.
var domainErrors = []struct {
	target     error
	encoreCode errs.ErrCode
	domainCode string
}{
	{billstore.ErrInvalidInput, errs.InvalidArgument, CodeInvalidRequest},             // 400
	{billstore.ErrNotFound, errs.NotFound, CodeBillNotFound},                          // 404
	{billstore.ErrAlreadyClosed, errs.Aborted, CodeBillAlreadyClosed},                 // 409
	{billstore.ErrInvalidPeriod, errs.InvalidArgument, CodeInvalidBillingPeriod},      // 400
	{billstore.ErrUnsupportedCurrency, errs.InvalidArgument, CodeUnsupportedCurrency}, // 400
	{billstore.ErrCurrencyMismatch, errs.FailedPrecondition, CodeCurrencyMismatch},    // 400
	{billstore.ErrInvalidAmount, errs.InvalidArgument, CodeInvalidAmount},             // 400
	{billstore.ErrIdempotencyConflict, errs.AlreadyExists, CodeIdempotencyConflict},   // 409
	{billstore.ErrTotalOverflow, errs.OutOfRange, CodeBillTotalOverflow},              // 400
}

// newError builds an Encore API error. It uses a struct literal rather than
// errs.B() so it also works outside the Encore runtime (e.g. in go test).
func newError(code errs.ErrCode, domainCode, message string) error {
	return &errs.Error{Code: code, Message: message, Details: ErrorDetails{Code: domainCode}}
}

// internalError logs the underlying cause and returns an error whose message
// does not leak internal details to clients.
func internalError(ctx context.Context, code errs.ErrCode, domainCode, message string, cause error) error {
	slog.ErrorContext(ctx, message, "code", domainCode, "error", cause)
	return newError(code, domainCode, message)
}

// mapError converts billstore errors into Encore API errors with proper HTTP
// status codes. Unrecognized errors become 500 PERSISTENCE_ERROR.
func mapError(ctx context.Context, err error) error {
	for _, m := range domainErrors {
		if errors.Is(err, m.target) {
			return newError(m.encoreCode, m.domainCode, err.Error())
		}
	}
	return internalError(ctx, errs.Internal, CodePersistenceError, "failed to access bill storage", err)
}
