package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestCLIDemoOutput(t *testing.T) {
	var out, errBuf bytes.Buffer
	if code := run(&out, &errBuf); code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr=%s)", code, errBuf.String())
	}
	got := out.String()
	if !strings.Contains(got, "B+Tree height=") || !strings.Contains(got, "Index role=admin: 2 rows") {
		t.Fatalf("unexpected CLI output: %q", got)
	}
}
