package main

import "syscall"

func exactPauses() {}

// pause stops this thread for ns. Unlike time.Sleep it is exact, but holds up
// the thread.
func pause(ns int64) {
	if ns <= 0 {
		return
	}
	tv := syscall.NsecToTimeval(max(ns, 1000))
	syscall.Select(0, nil, nil, nil, &tv)
}
