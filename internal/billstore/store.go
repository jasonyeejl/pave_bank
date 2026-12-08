// Package billstore persists bills, line items, and idempotency records in SQLite.
//
// SQLite is the authoritative record for all financial data. Every mutation
// runs inside an immediate (write-locked) transaction so that check-then-write
// sequences such as idempotency lookups and bill closure are race-free.
package billstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	_ "modernc.org/sqlite" // Registers the "sqlite" database/sql driver.
)

// Bill statuses.
const (
	StatusOpen   = "OPEN"
	StatusClosed = "CLOSED"
)

// Supported bill currencies.
const (
	CurrencyGEL = "GEL"
	CurrencyUSD = "USD"
)

// DefaultPath is the SQLite database path used when none is configured.
const DefaultPath = "pavebank.db"

// Domain errors returned by Store methods. Callers should match them with errors.Is.
var (
	ErrInvalidInput        = errors.New("invalid input")
	ErrNotFound            = errors.New("bill not found")
	ErrAlreadyClosed       = errors.New("bill is already closed")
	ErrInvalidPeriod       = errors.New("period start must be before period end")
	ErrUnsupportedCurrency = errors.New("unsupported currency")
	ErrCurrencyMismatch    = errors.New("line-item currency does not match bill currency")
	ErrInvalidAmount       = errors.New("amount must be greater than zero")
	ErrIdempotencyConflict = errors.New("idempotency key was reused with different data")
	ErrTotalOverflow       = errors.New("bill total overflows int64 minor units")
)

// errCorruptData marks stored data that violates an invariant. It is
// deliberately unexported so API layers treat it as an internal error.
var errCorruptData = errors.New("stored bill data is inconsistent")

const schema = `
CREATE TABLE IF NOT EXISTS bills (
  id TEXT PRIMARY KEY,
  customer_id TEXT NOT NULL,
  period_start TEXT NOT NULL,
  period_end TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('OPEN','CLOSED')),
  currency TEXT NOT NULL CHECK(currency IN ('GEL','USD')),
  total_minor_units INTEGER NOT NULL DEFAULT 0,
  workflow_id TEXT NOT NULL,
  idempotency_key TEXT,
  created_at TEXT NOT NULL,
  closed_at TEXT,
  UNIQUE(idempotency_key)
);
CREATE TABLE IF NOT EXISTS line_items (
  id TEXT PRIMARY KEY,
  bill_id TEXT NOT NULL,
  description TEXT NOT NULL,
  amount_minor_units INTEGER NOT NULL CHECK(amount_minor_units > 0),
  currency TEXT NOT NULL CHECK(currency IN ('GEL','USD')),
  source_reference TEXT,
  idempotency_key TEXT,
  created_at TEXT NOT NULL,
  FOREIGN KEY(bill_id) REFERENCES bills(id),
  UNIQUE(bill_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_line_items_bill ON line_items(bill_id);
CREATE INDEX IF NOT EXISTS idx_bills_status ON bills(status);
`

const (
	billColumns                = `id,customer_id,period_start,period_end,status,currency,total_minor_units,workflow_id,created_at,closed_at`
	selectBillByID             = `SELECT ` + billColumns + ` FROM bills WHERE id=?`
	selectBillByIdempotencyKey = `SELECT ` + billColumns + ` FROM bills WHERE idempotency_key=?`

	lineItemColumns          = `id,bill_id,description,amount_minor_units,currency,source_reference,created_at`
	selectItemsByBill        = `SELECT ` + lineItemColumns + ` FROM line_items WHERE bill_id=? ORDER BY created_at,id`
	selectItemByIdempotency  = `SELECT ` + lineItemColumns + ` FROM line_items WHERE bill_id=? AND idempotency_key=?`
	selectItemAmountsForBill = `SELECT amount_minor_units FROM line_items WHERE bill_id=?`
)

// Bill is a customer's fee bill for a single billing period and currency.
type Bill struct {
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
	LineItems       []LineItem `json:"line_items,omitempty"`
}

// LineItem is a single fee accrued on a bill, in integer minor units.
type LineItem struct {
	ID               string    `json:"id"`
	BillID           string    `json:"bill_id"`
	Description      string    `json:"description"`
	AmountMinorUnits int64     `json:"amount_minor_units"`
	Currency         string    `json:"currency"`
	SourceReference  string    `json:"source_reference,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
}

// Store provides transactional access to persisted bills and line items.
type Store struct{ db *sql.DB }

// queryer is implemented by both *sql.DB and *sql.Tx.
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// rowScanner is implemented by both *sql.Row and *sql.Rows.
type rowScanner interface {
	Scan(dest ...any) error
}

// Open opens (or creates) the SQLite database at path, applies the schema, and
// runs pending data migrations. An empty path falls back to DefaultPath.
func Open(path string) (*Store, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		path = DefaultPath
	}
	db, err := sql.Open("sqlite", dataSourceName(path))
	if err != nil {
		return nil, fmt.Errorf("open sqlite database: %w", err)
	}
	// A single connection serializes access within the process; busy_timeout
	// and immediate transactions handle contention with other processes.
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite database: %w", err)
	}
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	if err := migrate(context.Background(), db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate database: %w", err)
	}
	return &Store{db: db}, nil
}

// dataSourceName builds a SQLite "file:" URI. The path is percent-encoded so
// file names containing '?', '#', '%' or spaces are not mistaken for URI
// syntax; the driver still applies the underscore-prefixed options.
func dataSourceName(path string) string {
	query := url.Values{}
	query.Add("_pragma", "foreign_keys(1)")
	query.Add("_pragma", "busy_timeout(5000)")
	query.Set("_txlock", "immediate")
	return "file:" + (&url.URL{Path: path}).EscapedPath() + "?" + query.Encode()
}

// schemaVersion is stored in PRAGMA user_version.
//
//	1: timestamps are stored in fixed-width UTC format (timeLayout).
const schemaVersion = 1

// migrate upgrades existing data to schemaVersion. It runs in one immediate
// transaction, so concurrent processes opening the same file are safe.
func migrate(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var version int
	if err := tx.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		return err
	}
	if version >= schemaVersion {
		return nil
	}
	if err := normalizeTimestamps(ctx, tx, "bills", "period_start", "period_end", "created_at", "closed_at"); err != nil {
		return err
	}
	if err := normalizeTimestamps(ctx, tx, "line_items", "created_at"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`PRAGMA user_version = %d`, schemaVersion)); err != nil {
		return err
	}
	return tx.Commit()
}

// normalizeTimestamps rewrites timestamp columns stored in the old variable-
// width RFC3339Nano format into timeLayout. table and columns are constants.
func normalizeTimestamps(ctx context.Context, tx *sql.Tx, table string, columns ...string) error {
	rows, err := tx.QueryContext(ctx, `SELECT id,`+strings.Join(columns, ",")+` FROM `+table)
	if err != nil {
		return err
	}
	type update struct {
		id, column, value string
	}
	var updates []update
	for rows.Next() {
		var id string
		values := make([]sql.NullString, len(columns))
		dest := []any{&id}
		for i := range values {
			dest = append(dest, &values[i])
		}
		if err := rows.Scan(dest...); err != nil {
			_ = rows.Close()
			return err
		}
		for i, v := range values {
			if !v.Valid {
				continue
			}
			t, err := parseTime(columns[i], v.String)
			if err != nil {
				_ = rows.Close()
				return fmt.Errorf("%s %s: %w", table, id, err)
			}
			if normalized := formatTime(t); normalized != v.String {
				updates = append(updates, update{id, columns[i], normalized})
			}
		}
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, u := range updates {
		if _, err := tx.ExecContext(ctx, `UPDATE `+table+` SET `+u.column+`=? WHERE id=?`, u.value, u.id); err != nil {
			return err
		}
	}
	return nil
}

// OpenEnv opens the database at PAVEBANK_DB_PATH, or DefaultPath if unset.
func OpenEnv() (*Store, error) { return Open(os.Getenv("PAVEBANK_DB_PATH")) }

// Close releases the underlying database connection.
func (s *Store) Close() error { return s.db.Close() }

// CreateBill creates an OPEN bill. When idem is non-empty, a retry with the
// same payload returns the existing bill and a retry with a different payload
// returns ErrIdempotencyConflict.
func (s *Store) CreateBill(ctx context.Context, customerID string, start, end time.Time, currency, idem string) (*Bill, error) {
	customerID = strings.TrimSpace(customerID)
	currency = normalizeCurrency(currency)
	idem = strings.TrimSpace(idem)
	if customerID == "" {
		return nil, fmt.Errorf("%w: customer_id is required", ErrInvalidInput)
	}
	if !start.Before(end) {
		return nil, ErrInvalidPeriod
	}
	if !isSupportedCurrency(currency) {
		return nil, ErrUnsupportedCurrency
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	if idem != "" {
		existing, err := getBill(ctx, tx, selectBillByIdempotencyKey, idem)
		switch {
		case err == nil:
			if existing.CustomerID != customerID || !existing.PeriodStart.Equal(start) ||
				!existing.PeriodEnd.Equal(end) || existing.Currency != currency {
				return nil, ErrIdempotencyConflict
			}
			if err := tx.Commit(); err != nil {
				return nil, err
			}
			return existing, nil
		case !errors.Is(err, ErrNotFound):
			return nil, err
		}
	}

	id := uuid.NewString()
	_, err = tx.ExecContext(ctx,
		`INSERT INTO bills(id,customer_id,period_start,period_end,status,currency,total_minor_units,workflow_id,idempotency_key,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)`,
		id, customerID, formatTime(start), formatTime(end), StatusOpen, currency, 0, WorkflowID(id), nullable(idem), formatTime(time.Now()))
	if err != nil {
		return nil, err
	}
	bill, err := getBill(ctx, tx, selectBillByID, id)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return bill, nil
}

// GetBill returns the bill with its line items, or ErrNotFound.
func (s *Store) GetBill(ctx context.Context, id string) (*Bill, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, fmt.Errorf("%w: bill id is required", ErrInvalidInput)
	}
	return getBill(ctx, s.db, selectBillByID, id)
}

// AddItem accrues a positive line item on an OPEN bill in the bill's currency.
// When idem is non-empty, retries with the same payload return the original item.
func (s *Store) AddItem(ctx context.Context, billID, description string, amount int64, currency, source, idem string) (*LineItem, error) {
	billID = strings.TrimSpace(billID)
	description = strings.TrimSpace(description)
	currency = normalizeCurrency(currency)
	source = strings.TrimSpace(source)
	idem = strings.TrimSpace(idem)
	if billID == "" {
		return nil, fmt.Errorf("%w: bill_id is required", ErrInvalidInput)
	}
	if description == "" {
		return nil, fmt.Errorf("%w: description is required", ErrInvalidInput)
	}
	if amount <= 0 {
		return nil, ErrInvalidAmount
	}
	if !isSupportedCurrency(currency) {
		return nil, ErrUnsupportedCurrency
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var status, billCurrency string
	err = tx.QueryRowContext(ctx, `SELECT status,currency FROM bills WHERE id=?`, billID).Scan(&status, &billCurrency)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if status == StatusClosed {
		return nil, ErrAlreadyClosed
	}
	if billCurrency != currency {
		return nil, ErrCurrencyMismatch
	}

	if idem != "" {
		existing, err := scanLineItem(tx.QueryRowContext(ctx, selectItemByIdempotency, billID, idem))
		switch {
		case err == nil:
			if existing.Description != description || existing.AmountMinorUnits != amount ||
				existing.Currency != currency || existing.SourceReference != source {
				return nil, ErrIdempotencyConflict
			}
			if err := tx.Commit(); err != nil {
				return nil, err
			}
			return existing, nil
		case !errors.Is(err, sql.ErrNoRows):
			return nil, err
		}
	}

	// Reject an item that would make the bill total overflow, so a bill that
	// cannot be closed is never persisted.
	total, err := sumItems(ctx, tx, billID)
	if err != nil {
		return nil, err
	}
	if total > math.MaxInt64-amount {
		return nil, ErrTotalOverflow
	}

	item := &LineItem{
		ID:               uuid.NewString(),
		BillID:           billID,
		Description:      description,
		AmountMinorUnits: amount,
		Currency:         currency,
		SourceReference:  source,
		CreatedAt:        time.Now().UTC(),
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO line_items(id,bill_id,description,amount_minor_units,currency,source_reference,idempotency_key,created_at) VALUES(?,?,?,?,?,?,?,?)`,
		item.ID, item.BillID, item.Description, item.AmountMinorUnits, item.Currency, nullable(item.SourceReference), nullable(idem), formatTime(item.CreatedAt))
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return item, nil
}

// CloseBill totals the bill's line items and marks it CLOSED. Closing an
// already-closed bill is a no-op that returns the stored bill.
func (s *Store) CloseBill(ctx context.Context, id string) (*Bill, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, fmt.Errorf("%w: bill id is required", ErrInvalidInput)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var status string
	err = tx.QueryRowContext(ctx, `SELECT status FROM bills WHERE id=?`, id).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	if status != StatusClosed {
		total, err := sumItems(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE bills SET status=?,total_minor_units=?,closed_at=? WHERE id=?`,
			StatusClosed, total, formatTime(time.Now()), id); err != nil {
			return nil, err
		}
	}

	bill, err := getBill(ctx, tx, selectBillByID, id)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return bill, nil
}

// WorkflowID returns the Temporal workflow ID for a bill.
func WorkflowID(billID string) string { return "bill-" + billID }

// ListOpenBills returns all OPEN bills without their line items, oldest first.
// It is used to reconcile bills with their Temporal workflows.
func (s *Store) ListOpenBills(ctx context.Context) ([]Bill, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+billColumns+` FROM bills WHERE status=? ORDER BY created_at,id`, StatusOpen)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	bills := []Bill{}
	for rows.Next() {
		bill, err := scanBill(rows)
		if err != nil {
			return nil, err
		}
		bills = append(bills, *bill)
	}
	return bills, rows.Err()
}

func getBill(ctx context.Context, q queryer, query, arg string) (*Bill, error) {
	bill, err := scanBill(q.QueryRowContext(ctx, query, arg))
	if err != nil {
		return nil, err
	}
	if bill.LineItems, err = listItems(ctx, q, bill.ID); err != nil {
		return nil, err
	}
	return bill, nil
}

func scanBill(row rowScanner) (*Bill, error) {
	var b Bill
	var startText, endText, createdText string
	var closedText sql.NullString
	err := row.Scan(&b.ID, &b.CustomerID, &startText, &endText, &b.Status, &b.Currency,
		&b.TotalMinorUnits, &b.WorkflowID, &createdText, &closedText)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if b.PeriodStart, err = parseTime("period_start", startText); err != nil {
		return nil, err
	}
	if b.PeriodEnd, err = parseTime("period_end", endText); err != nil {
		return nil, err
	}
	if b.CreatedAt, err = parseTime("created_at", createdText); err != nil {
		return nil, err
	}
	if closedText.Valid {
		closedAt, err := parseTime("closed_at", closedText.String)
		if err != nil {
			return nil, err
		}
		b.ClosedAt = &closedAt
	}
	return &b, nil
}

// scanLineItem returns sql.ErrNoRows unchanged so callers can distinguish
// a missing item from a missing bill.
func scanLineItem(row rowScanner) (*LineItem, error) {
	var item LineItem
	var source sql.NullString
	var createdText string
	if err := row.Scan(&item.ID, &item.BillID, &item.Description, &item.AmountMinorUnits,
		&item.Currency, &source, &createdText); err != nil {
		return nil, err
	}
	item.SourceReference = source.String
	createdAt, err := parseTime("created_at", createdText)
	if err != nil {
		return nil, err
	}
	item.CreatedAt = createdAt
	return &item, nil
}

func listItems(ctx context.Context, q queryer, billID string) ([]LineItem, error) {
	rows, err := q.QueryContext(ctx, selectItemsByBill, billID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := []LineItem{}
	for rows.Next() {
		item, err := scanLineItem(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, *item)
	}
	return items, rows.Err()
}

func sumItems(ctx context.Context, q queryer, billID string) (int64, error) {
	rows, err := q.QueryContext(ctx, selectItemAmountsForBill, billID)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	var total int64
	for rows.Next() {
		var amount int64
		if err := rows.Scan(&amount); err != nil {
			return 0, err
		}
		if amount <= 0 {
			// Prevented by the schema CHECK and AddItem; reaching this means the
			// database was modified externally, which is not a client error.
			return 0, fmt.Errorf("bill %s has non-positive stored amount %d: %w", billID, amount, errCorruptData)
		}
		if total > math.MaxInt64-amount {
			return 0, ErrTotalOverflow
		}
		total += amount
	}
	return total, rows.Err()
}

func normalizeCurrency(currency string) string {
	return strings.ToUpper(strings.TrimSpace(currency))
}

func isSupportedCurrency(currency string) bool {
	return currency == CurrencyGEL || currency == CurrencyUSD
}

func formatTime(v time.Time) string { return v.UTC().Format(timeLayout) }

// timeLayout is fixed-width (always nine fractional digits, always UTC "Z"),
// so stored timestamps sort correctly as text in ORDER BY. time.RFC3339Nano
// trims trailing zeros, which breaks text ordering within the same second.
const timeLayout = "2006-01-02T15:04:05.000000000Z07:00"

// parseTime accepts both timeLayout and older variable-width RFC3339Nano values.
func parseTime(field, v string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse stored %s %q: %w", field, v, err)
	}
	return t, nil
}

func nullable(v string) any {
	v = strings.TrimSpace(v)
	if v == "" {
		return nil
	}
	return v
}
