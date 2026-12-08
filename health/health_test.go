package health

import (
	"context"
	"testing"
)

func TestCheck(t *testing.T) {
	response, err := Check(context.Background())
	if err != nil {
		t.Fatalf("Check() error = %v", err)
	}
	if response.Status != "ok" {
		t.Fatalf("Check() status = %q, want %q", response.Status, "ok")
	}
}
