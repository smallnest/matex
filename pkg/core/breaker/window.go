package breaker

import "time"

type ratioWindow struct {
	slots         []slot
	span          time.Duration
	width         time.Duration
	lastSlotStart int64
	lastSlotIdx   int
	total         int
	failures      int
}

const ratioBuckets = 10

type slot struct {
	start    time.Time
	total    int
	failures int
}

func newWindow(window time.Duration) *ratioWindow {
	width := max(window/ratioBuckets, time.Nanosecond)
	return &ratioWindow{
		slots:         make([]slot, ratioBuckets),
		span:          width * ratioBuckets,
		width:         width,
		lastSlotStart: -1,
	}
}

func (w *ratioWindow) add(now time.Time, success bool) {
	s := w.advance(now)
	s.total++
	w.total++
	if !success {
		s.failures++
		w.failures++
	}
}

func (w *ratioWindow) advance(now time.Time) *slot {
	width := uint64(w.width)
	ns := now.UnixNano()
	startNs := int64(uint64(ns) / width * width)
	if startNs < 0 && ns%int64(width) != 0 {
		startNs -= int64(width)
	}
	// O(1) fast-path when consecutive events land in the same bucket.
	if startNs == w.lastSlotStart && !w.slots[w.lastSlotIdx].start.IsZero() {
		return &w.slots[w.lastSlotIdx]
	}

	for i := range w.slots {
		if s := &w.slots[i]; !s.start.IsZero() && now.Sub(s.start) >= w.span {
			w.total -= s.total
			w.failures -= s.failures
			*s = slot{}
		}
	}

	start := time.Unix(0, startNs)
	idx := int((uint64(startNs) / width) % uint64(len(w.slots)))
	s := &w.slots[idx]
	if !s.start.Equal(start) {
		w.total -= s.total
		w.failures -= s.failures
		*s = slot{start: start}
	}
	w.lastSlotStart = startNs
	w.lastSlotIdx = idx
	return s
}

func (w *ratioWindow) tripped(ratio float64, min int) (bool, int) {
	if w.total < min {
		return false, w.total
	}
	return float64(w.failures)/float64(w.total) >= ratio, w.total
}

func (w *ratioWindow) clear() {
	for i := range w.slots {
		w.slots[i] = slot{}
	}
	w.total, w.failures = 0, 0
	w.lastSlotStart = -1
}
