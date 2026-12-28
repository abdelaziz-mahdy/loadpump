//go:build !linux && !darwin

package pause

import "time"

func exactPauses() {}

func For(ns int64) { time.Sleep(time.Duration(ns)) }
