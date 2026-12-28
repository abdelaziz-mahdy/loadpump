package main

import "syscall"

// poller tells a thread which of its connections have news.
type poller struct {
	fd     int
	events [512]syscall.Kevent_t
	byFD   []int32 // which connection a file descriptor belongs to
}

func (p *poller) open() (err error) {
	p.fd, err = syscall.Kqueue()
	return err
}

func (p *poller) ask(fd, i, filter, flags int) error {
	for len(p.byFD) <= fd {
		p.byFD = append(p.byFD, 0)
	}
	p.byFD[fd] = int32(i)
	var ev [1]syscall.Kevent_t
	syscall.SetKevent(&ev[0], fd, filter, flags)
	_, err := syscall.Kevent(p.fd, ev[:], nil, nil)
	return err
}

// connecting asks for news once connection i is up, or has failed.
func (p *poller) connecting(fd, i int) error {
	return p.ask(fd, i, syscall.EVFILT_WRITE, syscall.EV_ADD|syscall.EV_ONESHOT)
}

// reading asks for news when connection i, now up, has something to read.
func (p *poller) reading(fd, i int) error {
	return p.ask(fd, i, syscall.EVFILT_READ, syscall.EV_ADD)
}

// look returns how many connections have news, without waiting.
func (p *poller) look() int {
	n, err := syscall.Kevent(p.fd, nil, p.events[:], &syscall.Timespec{})
	if err == syscall.EINTR {
		return 0
	}
	if err != nil {
		panic("kevent: " + err.Error())
	}
	return n
}

// conn is the k-th connection with news.
func (p *poller) conn(k int) int { return int(p.byFD[p.events[k].Ident]) }

func sleep(ns int64) {
	if ns <= 0 {
		return
	}
	tv := syscall.NsecToTimeval(max(ns, 1000))
	syscall.Select(0, nil, nil, nil, &tv)
}

func again(call func(int, []byte) (int, error), fd int, b []byte) (int, syscall.Errno) {
	for {
		n, err := call(fd, b)
		if err == nil {
			return n, 0
		}
		if e, _ := err.(syscall.Errno); e != syscall.EINTR {
			return n, e
		}
	}
}

func read(fd int, b []byte) (int, syscall.Errno) { return again(syscall.Read, fd, b) }

func write(fd int, b []byte) (int, syscall.Errno) { return again(syscall.Write, fd, b) }

func socket(family int) (int, error) {
	fd, err := syscall.Socket(family, syscall.SOCK_STREAM, 0)
	if err != nil {
		return -1, err
	}
	syscall.CloseOnExec(fd)
	syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_NOSIGPIPE, 1)
	if err := syscall.SetNonblock(fd, true); err != nil {
		syscall.Close(fd)
		return -1, err
	}
	return fd, nil
}
