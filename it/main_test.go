//go:build integration

package it

import (
	"fmt"
	"os"
	"testing"
)

var stack *Stack

// TestMain builds the adapter once and starts the signalling stack (see stack.go for the environment variables).
func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	dir, err := os.MkdirTemp("", "pioneer-it-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer os.RemoveAll(dir)
	if adapterBinary, err = buildAdapter(dir); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if stack, err = StartStack(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer stack.Stop()
	return m.Run()
}
