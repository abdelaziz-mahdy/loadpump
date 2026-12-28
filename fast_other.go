//go:build !linux && !darwin

package main

import (
	"runtime"
	"time"
)

const noFast = "the fast engine does not run on " + runtime.GOOS

func fast(config, int, int) summary { panic(noFast) }

func sleep(ns int64) { time.Sleep(time.Duration(ns)) }
