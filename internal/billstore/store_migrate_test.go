package billstore

import (
	"errors"
	"path/filepath"
	"sort"
	"testing"
	"time"
)

func TestFormatTimeSortsChronologicallyAsText(t *testing.T) {
	base := time.Date(2026, 12, 9, 10, 0, 5, 0, time.UTC)
	// These are exactly the cases RFC3339Nano gets wrong as text: a whole
	// second vs. a fraction, and .1 vs .12 (trailing zero trimmed).
	times := []time.Time{
		base,
		base.Add(100 * time.Millisecond),
		base.Add(120 * time.Millisecond),
		base.Add(500 * time.Millisecond),
		base.Add(time.Second),
	}
	texts := make([]string, len(times))
	for i, v := range times {
		texts[i] = formatTime(v)
		if len(texts[i]) != len(texts[0]) {
			t.Fatalf("formatTime(%v) = %q has variable width", v, texts[i])
		}
	}
	if !sort.StringsAreSorted(texts) {
		t.Fatalf("formatted timestamps do not sort chronologically: %v", texts)
	}
	for i, text := range texts {
		parsed, err := parseTime("t", text)
		if err != nil || !parsed.Equal(times[i]) {
			t.Fatalf("round trip %q = %v, %v; want %v", text, parsed, err, times[i])
		}
	}
}

func TestListItemsOrderedWithinSameSecond(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	start, end := testPeriod()
	bill, err := s.CreateBill(ctx, "c", start, end, CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 9, 10, 0, 5, 0, time.UTC)
	// Insert out of order; IDs chosen so ordering by id alone would be wrong too.
	for _, it := range []struct {
		id     string
		offset time.Duration
	}{{"a", 500 * time.Millisecond}, {"b", 0}, {"c", 120 * time.Millisecond}, {"d", 100 * time.Millisecond}} {
		if _, err := s.db.ExecContext(ctx,
			`INSERT INTO line_items(id,bill_id,description,amount_minor_units,currency,created_at) VALUES(?,?,?,1,'USD',?)`,
			it.id, bill.ID, it.id, formatTime(base.Add(it.offset))); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.GetBill(ctx, bill.ID)
	if err != nil {
		t.Fatal(err)
	}
	var order string
	for _, item := range got.LineItems {
		order += item.ID
	}
	if order != "bdca" {
		t.Fatalf("item order = %q, want chronological %q", order, "bdca")
	}
}

func TestMigrateNormalizesLegacyTimestamps(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "legacy.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	start, end := testPeriod()
	bill, err := s.CreateBill(ctx, "c", start, end, CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a database written by the previous version: RFC3339Nano values
	// (trailing zeros trimmed) and user_version 0.
	legacy := "2026-12-09T10:00:05.1Z"
	if _, err := s.db.ExecContext(ctx, `UPDATE bills SET created_at=? WHERE id=?`, legacy, bill.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `PRAGMA user_version = 0`); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	var stored string
	var version int
	if err := s.db.QueryRowContext(ctx, `SELECT created_at FROM bills WHERE id=?`, bill.ID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if stored != "2026-12-09T10:00:05.100000000Z" || version != schemaVersion {
		t.Fatalf("after migration created_at = %q, user_version = %d", stored, version)
	}
}

func TestOpenHandlesSpecialCharactersInPath(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pave bank?#%.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	matches, err := filepath.Glob(filepath.Join(dir, "*.db"))
	if err != nil || len(matches) != 1 || matches[0] != path {
		t.Fatalf("database files = %v, want exactly %q", matches, path)
	}
}

func TestCorruptStoredAmountIsNotAClientError(t *testing.T) {
	ctx := t.Context()
	s := testStore(t)
	start, end := testPeriod()
	bill, err := s.CreateBill(ctx, "c", start, end, CurrencyUSD, "")
	if err != nil {
		t.Fatal(err)
	}
	// Bypass the CHECK constraint to simulate external corruption.
	if _, err := s.db.ExecContext(ctx, `PRAGMA ignore_check_constraints = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx,
		`INSERT INTO line_items(id,bill_id,description,amount_minor_units,currency,created_at) VALUES('bad',?,'x',-5,'USD',?)`,
		bill.ID, formatTime(time.Now())); err != nil {
		t.Fatal(err)
	}
	_, err = s.CloseBill(ctx, bill.ID)
	if !errors.Is(err, errCorruptData) || errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("CloseBill() error = %v, want errCorruptData and not ErrInvalidAmount", err)
	}
}
