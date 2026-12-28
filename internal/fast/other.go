//go:build !linux && !darwin

package fast

import (
	"errors"
	"runtime"

	"github.com/abdelaziz-mahdy/loadpump/internal/load"
)

const Missing = "the fast engine does not run on " + runtime.GOOS

func Run(load.Config, int, int) (load.Summary, error) { return load.Summary{}, errors.New(Missing) }
