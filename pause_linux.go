package main

import (
	"syscall"
	"unsafe"
)

// exactPauses makes this thread wake when asked, not up to 50 us later.
func exactPauses() {
	const setTimerSlack = 29
	syscall.RawSyscall(syscall.SYS_PRCTL, setTimerSlack, 1, 0)
}

// pause stops this thread for ns. Unlike time.Sleep it is exact, but holds up
// the thread.
func pause(ns int64) {
	if ns <= 0 {
		return
	}
	ts := syscall.NsecToTimespec(ns)
	syscall.RawSyscall(syscall.SYS_NANOSLEEP, uintptr(unsafe.Pointer(&ts)), 0, 0)
}
