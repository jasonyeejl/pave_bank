// Package bills exposes the bill lifecycle HTTP API: creation, retrieval,
// fee accrual, and manual closure.
package bills

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"encore.app/pave-bank-fees-api/internal/billstore"
	"encore.app/pave-bank-fees-api/internal/billtemporal"
	"encore.app/pave-bank-fees-api/internal/temporalconfig"
	"encore.dev/beta/errs"
	"go.temporal.io/sdk/client"
)

// temporalTimeout bounds each Temporal call (start or signal).
const temporalTimeout = 10 * time.Second

// amountPattern accepts a non-negative decimal with up to two fractional digits.
var amountPattern = regexp.MustCompile(`^[0-9]+(\.[0-9]{1,2})?$`)

// errTemporalConfig marks Temporal configuration failures, as opposed to
// connectivity failures, so they can map to different HTTP statuses.
var errTemporalConfig = errors.New("temporal configuration error")

// workflowService abstracts Temporal so handlers can be tested without a server.
type workflowService interface {
	Start(ctx context.Context, bill *billstore.Bill) error
	SignalClose(ctx context.Context, workflowID string) error
}

// Process-wide dependencies, created lazily on first use. Failures are not
// cached, so a transient problem (e.g. a missing env var that is then fixed,
// or a locked database file) does not require restarting the service.
var (
	storeMu sync.Mutex
	store   *billstore.Store

	workflowsMu sync.Mutex
	workflows   workflowService
)

func getStore(ctx context.Context) (*billstore.Store, error) {
	storeMu.Lock()
	defer storeMu.Unlock()
	if store == nil {
		s, err := billstore.OpenEnv()
		if err != nil {
			return nil, internalError(ctx, errs.Internal, CodePersistenceError, "bill storage is unavailable", err)
		}
		store = s
	}
	return store, nil
}

// getWorkflows returns a workflow service backed by one shared, lazily
// connecting Temporal client (gRPC reconnects automatically if Temporal restarts).
func getWorkflows() (workflowService, error) {
	workflowsMu.Lock()
	defer workflowsMu.Unlock()
	if workflows == nil {
		config, err := temporalconfig.FromEnv()
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errTemporalConfig, err)
		}
		c, err := client.NewLazyClient(client.Options{HostPort: config.HostPort, Namespace: config.Namespace})
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errTemporalConfig, err)
		}
		workflows = billtemporal.Workflows{Client: c, TaskQueue: config.TaskQueue}
	}
	return workflows, nil
}

// CreateRequest is the payload for POST /bills.
type CreateRequest struct {
	CustomerID     string `json:"customer_id"`
	PeriodStart    string `json:"period_start"`
	PeriodEnd      string `json:"period_end"`
	Currency       string `json:"currency"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

// AddItemParams is the payload for POST /bills/:id/items. Provide exactly one
// of AmountMinorUnits (integer minor units) or Amount (decimal string, e.g. "2.50").
type AddItemParams struct {
	Description      string `json:"description"`
	AmountMinorUnits int64  `json:"amount_minor_units,omitempty"`
	Amount           string `json:"amount,omitempty"`
	Currency         string `json:"currency"`
	SourceReference  string `json:"source_reference,omitempty"`
	IdempotencyKey   string `json:"idempotency_key,omitempty"`
}

// BillResponse is a bill as returned by the API. TotalMinorUnits is the final
// total once the bill is CLOSED and 0 while it is OPEN.
type BillResponse struct {
	HTTPStatus      int        `encore:"httpstatus"`
	ID              string     `json:"id"`
	CustomerID      string     `json:"customer_id"`
	PeriodStart     time.Time  `json:"period_start"`
	PeriodEnd       time.Time  `json:"period_end"`
	Status          string     `json:"status"`
	Currency        string     `json:"currency"`
	TotalMinorUnits int64      `json:"total_minor_units"`
	WorkflowID      string     `json:"workflow_id"`
	CreatedAt       time.Time  `json:"created_at"`
	ClosedAt        *time.Time `json:"closed_at,omitempty"`
	LineItems       []LineItem `json:"line_items"`
}

// LineItem is a line item as embedded in a BillResponse.
type LineItem struct {
	ID               string    `json:"id"`
	BillID           string    `json:"bill_id"`
	Description      string    `json:"description"`
	AmountMinorUnits int64     `json:"amount_minor_units"`
	Currency         string    `json:"currency"`
	SourceReference  string    `json:"source_reference,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
}

// LineItemResponse is the response to POST /bills/:id/items: a LineItem plus
// the HTTP status. (Encore only honors httpstatus on the top-level response.)
type LineItemResponse struct {
	HTTPStatus       int       `encore:"httpstatus"`
	ID               string    `json:"id"`
	BillID           string    `json:"bill_id"`
	Description      string    `json:"description"`
	AmountMinorUnits int64     `json:"amount_minor_units"`
	Currency         string    `json:"currency"`
	SourceReference  string    `json:"source_reference,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
}

// Create persists a new bill and starts its period-end Temporal workflow.
// It responds 201 Created, including for idempotent retries.
//
// SQLite is the source of truth: once the bill is saved, the request succeeds
// even if Temporal is temporarily unavailable. The worker's reconciliation
// loop starts the missing workflow, so clients never need to retry (which,
// without an idempotency_key, would create a duplicate bill).
//
//encore:api public method=POST path=/bills
func Create(ctx context.Context, req *CreateRequest) (*BillResponse, error) {
	start, err := time.Parse(time.RFC3339, req.PeriodStart)
	if err != nil {
		return nil, newError(errs.InvalidArgument, CodeInvalidBillingPeriod, "period_start must be an RFC3339 timestamp")
	}
	end, err := time.Parse(time.RFC3339, req.PeriodEnd)
	if err != nil {
		return nil, newError(errs.InvalidArgument, CodeInvalidBillingPeriod, "period_end must be an RFC3339 timestamp")
	}

	// Fail before persisting if Temporal is misconfigured: that is an operator
	// error which reconciliation cannot fix either.
	w, err := getWorkflows()
	if err != nil {
		return nil, internalError(ctx, errs.Internal, CodeTemporalConfigError, "workflow engine is not configured", err)
	}
	s, err := getStore(ctx)
	if err != nil {
		return nil, err
	}
	bill, err := s.CreateBill(ctx, req.CustomerID, start, end, req.Currency, req.IdempotencyKey)
	if err != nil {
		return nil, mapError(ctx, err)
	}

	// A CLOSED bill (idempotent retry after closure) needs no workflow.
	if billtemporal.NeedsWorkflow(bill) {
		startCtx, cancel := context.WithTimeout(ctx, temporalTimeout)
		err := w.Start(startCtx, bill)
		cancel()
		if err != nil {
			slog.WarnContext(ctx, "bill saved but workflow start failed; reconciliation will start it",
				"bill_id", bill.ID, "workflow_id", bill.WorkflowID, "error", err)
		}
	}
	return newBillResponse(bill, http.StatusCreated), nil
}

// Get returns a bill with its line items.
//
//encore:api public method=GET path=/bills/:id
func Get(ctx context.Context, id string) (*BillResponse, error) {
	s, err := getStore(ctx)
	if err != nil {
		return nil, err
	}
	bill, err := s.GetBill(ctx, id)
	if err != nil {
		return nil, mapError(ctx, err)
	}
	return newBillResponse(bill, http.StatusOK), nil
}

// AddItem accrues a fee line item on an open bill. It responds 201 Created,
// including for idempotent retries.
//
//encore:api public method=POST path=/bills/:id/items
func AddItem(ctx context.Context, id string, params *AddItemParams) (*LineItemResponse, error) {
	amount, err := resolveAmount(params)
	if err != nil {
		return nil, newError(errs.InvalidArgument, CodeInvalidAmount, err.Error())
	}
	s, err := getStore(ctx)
	if err != nil {
		return nil, err
	}
	item, err := s.AddItem(ctx, id, params.Description, amount, params.Currency, params.SourceReference, params.IdempotencyKey)
	if err != nil {
		return nil, mapError(ctx, err)
	}
	return newLineItemResponse(item, http.StatusCreated), nil
}

// resolveAmount returns the amount in minor units from exactly one of the
// two amount fields.
func resolveAmount(params *AddItemParams) (int64, error) {
	hasDecimal := strings.TrimSpace(params.Amount) != ""
	if hasDecimal && params.AmountMinorUnits != 0 {
		return 0, errors.New("provide either amount or amount_minor_units, not both")
	}
	if hasDecimal {
		return parseMinorUnits(params.Amount)
	}
	return params.AmountMinorUnits, nil
}

// Close closes a bill immediately and signals its workflow. SQLite is
// authoritative, so a failed signal is logged rather than returned: the
// workflow's own finalization is idempotent and converges on the same state.
//
//encore:api public method=POST path=/bills/:id/close
func Close(ctx context.Context, id string) (*BillResponse, error) {
	s, err := getStore(ctx)
	if err != nil {
		return nil, err
	}
	closed, err := s.CloseBill(ctx, id)
	if err != nil {
		return nil, mapError(ctx, err)
	}

	if err := signalClose(ctx, closed.WorkflowID); err != nil {
		slog.WarnContext(ctx, "bill closed but workflow signal failed",
			"bill_id", closed.ID, "workflow_id", closed.WorkflowID, "error", err)
	}
	return newBillResponse(closed, http.StatusOK), nil
}

func signalClose(ctx context.Context, workflowID string) error {
	w, err := getWorkflows()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, temporalTimeout)
	defer cancel()
	return w.SignalClose(ctx, workflowID)
}

func newBillResponse(bill *billstore.Bill, status int) *BillResponse {
	items := make([]LineItem, 0, len(bill.LineItems)) // always render "line_items": []
	for _, item := range bill.LineItems {
		items = append(items, LineItem{
			ID:               item.ID,
			BillID:           item.BillID,
			Description:      item.Description,
			AmountMinorUnits: item.AmountMinorUnits,
			Currency:         item.Currency,
			SourceReference:  item.SourceReference,
			CreatedAt:        item.CreatedAt,
		})
	}
	return &BillResponse{
		HTTPStatus:      status,
		ID:              bill.ID,
		CustomerID:      bill.CustomerID,
		PeriodStart:     bill.PeriodStart,
		PeriodEnd:       bill.PeriodEnd,
		Status:          bill.Status,
		Currency:        bill.Currency,
		TotalMinorUnits: bill.TotalMinorUnits,
		WorkflowID:      bill.WorkflowID,
		CreatedAt:       bill.CreatedAt,
		ClosedAt:        bill.ClosedAt,
		LineItems:       items,
	}
}

func newLineItemResponse(item *billstore.LineItem, status int) *LineItemResponse {
	return &LineItemResponse{
		HTTPStatus:       status,
		ID:               item.ID,
		BillID:           item.BillID,
		Description:      item.Description,
		AmountMinorUnits: item.AmountMinorUnits,
		Currency:         item.Currency,
		SourceReference:  item.SourceReference,
		CreatedAt:        item.CreatedAt,
	}
}

// parseMinorUnits converts an exact decimal string such as "10.50" into
// integer minor units (1050). It never uses floating point.
func parseMinorUnits(value string) (int64, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, errors.New("amount is required")
	}
	if !amountPattern.MatchString(value) {
		return 0, errors.New("amount must be a non-negative decimal with at most two decimal places")
	}
	wholeText, fractionText, _ := strings.Cut(value, ".")
	whole, err := strconv.ParseInt(wholeText, 10, 64)
	if err != nil {
		return 0, errors.New("amount overflow")
	}
	fractionText += strings.Repeat("0", 2-len(fractionText))
	fraction, err := strconv.ParseInt(fractionText, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("amount is invalid: %w", err)
	}
	if whole > (math.MaxInt64-fraction)/100 {
		return 0, errors.New("amount overflow")
	}
	return whole*100 + fraction, nil
}
