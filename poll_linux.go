package main

import (
	"syscall"
	"unsafe"
)

// poller tells a thread which of its connections have news.
type poller struct {
	fd     int
	events [512]syscall.EpollEvent
}

func (p *poller) open() (err error) {
	const setTimerSlack = 29 // wake when asked, not up to 50 us later
	syscall.RawSyscall(syscall.SYS_PRCTL, setTimerSlack, 1, 0)
	p.fd, err = syscall.EpollCreate1(0)
	return err
}

// connecting asks for news once connection i is up, or has failed.
func (p *poller) connecting(fd, i int) error {
	return syscall.EpollCtl(p.fd, syscall.EPOLL_CTL_ADD, fd, &syscall.EpollEvent{Events: syscall.EPOLLOUT | syscall.EPOLLONESHOT, Fd: int32(i)})
}

// reading asks for news when connection i, now up, has something to read.
func (p *poller) reading(fd, i int) error {
	return syscall.EpollCtl(p.fd, syscall.EPOLL_CTL_MOD, fd, &syscall.EpollEvent{Events: syscall.EPOLLIN, Fd: int32(i)})
}

// look returns how many connections have news, without waiting.
func (p *poller) look() int {
	n, _, e := syscall.RawSyscall6(syscall.SYS_EPOLL_PWAIT, uintptr(p.fd), uintptr(unsafe.Pointer(&p.events[0])),
		uintptr(len(p.events)), 0, 0, 0)
	if e == syscall.EINTR {
		return 0
	}
	if e != 0 {
		panic("epoll_pwait: " + e.Error())
	}
	return int(n)
}

// conn is the k-th connection with news.
func (p *poller) conn(k int) int { return int(p.events[k].Fd) }

func sleep(ns int64) {
	if ns <= 0 {
		return
	}
	ts := syscall.NsecToTimespec(ns)
	syscall.RawSyscall(syscall.SYS_NANOSLEEP, uintptr(unsafe.Pointer(&ts)), 0, 0)
}

func raw(trap, a, b, c uintptr) (int, syscall.Errno) {
	for {
		n, _, e := syscall.RawSyscall(trap, a, b, c)
		if e != syscall.EINTR {
			return int(n), e
		}
	}
}

func read(fd int, b []byte) (int, syscall.Errno) {
	return raw(syscall.SYS_READ, uintptr(fd), uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)))
}

func write(fd int, b []byte) (int, syscall.Errno) {
	return raw(syscall.SYS_WRITE, uintptr(fd), uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)))
}

func socket(family int) (int, error) {
	return syscall.Socket(family, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC, 0)
}
