//go:build !linux && !darwin

package main

import "time"

func exactPauses() {}

func pause(ns int64) { time.Sleep(time.Duration(ns)) }
