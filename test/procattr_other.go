//go:build !windows

package test

import "syscall"

// newProcessGroupAttr keeps a child in the terminal's process group on Unix, so a Ctrl+C reaches it as well and
// nothing outlives a cancelled scenario (the scenario's waits do not watch for cancellation). The Windows build
// starts a new process group instead, as before.
func newProcessGroupAttr() *syscall.SysProcAttr {
	return nil
}
