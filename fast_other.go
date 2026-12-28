//go:build !linux && !darwin

package main

import (
	"errors"
	"runtime"
)

const noFast = "the fast engine does not run on " + runtime.GOOS

func fast(config, int, int) (summary, error) { return summary{}, errors.New(noFast) }
