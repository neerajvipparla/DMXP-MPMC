package capi

import (
	"bytes"
	"os"
	"testing"
)

// The header is a copy, because a Go module contains only its own folder.
func TestHeaderIsUpToDate(t *testing.T) {
	original, err := os.ReadFile("../../../include/dmxp.h")
	if os.IsNotExist(err) {
		t.Skip("not in a checkout of the repository")
	}
	if err != nil {
		t.Fatal(err)
	}
	ours, err := os.ReadFile("dmxp.h")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(ours, original) {
		t.Error("run: cp include/dmxp.h go/internal/capi/dmxp.h")
	}
}
