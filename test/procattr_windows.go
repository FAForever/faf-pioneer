package test

import "syscall"

// newProcessGroupAttr starts a child in its own process group, so a Ctrl+C in the console does not reach it directly.
func newProcessGroupAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP}
}
