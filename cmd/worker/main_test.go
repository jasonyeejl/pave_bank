package main

import (
	"testing"
	"time"
)

func TestReconcileInterval(t *testing.T) {
	tests := map[string]time.Duration{"": defaultReconcileInterval, "30s": 30 * time.Second, " 2m ": 2 * time.Minute, "0": 0}
	for in, want := range tests {
		got, err := reconcileInterval(in)
		if err != nil || got != want {
			t.Errorf("reconcileInterval(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, bad := range []string{"soon", "-1m", "5"} {
		if _, err := reconcileInterval(bad); err == nil {
			t.Errorf("reconcileInterval(%q) error = nil", bad)
		}
	}
}
