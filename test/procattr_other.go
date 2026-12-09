//go:build !windows

package test

import "syscall"

// newProcessGroupAttr starts a child in its own process group, so a Ctrl+C in the terminal does not reach it directly.
func newProcessGroupAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}
