package sim

import (
	"io"
	"math/rand"
	"time"

	"mqsim/internal/clock"
)

func newTestClock() *clock.SimClock {
	return clock.NewSimClock(time.Date(2026, 11, 28, 8, 0, 0, 0, time.UTC))
}

func newTestRNG() *rand.Rand { return rand.New(rand.NewSource(1)) }

func readFull(r io.Reader, buf []byte) (int, error) {
	off := 0
	for off < len(buf) {
		n, err := r.Read(buf[off:])
		off += n
		if err == io.EOF {
			return off, nil
		}
		if err != nil {
			return off, err
		}
	}
	return off, nil
}
