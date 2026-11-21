package proxy

import "time"

type fullScanPeakEWMAPolicy struct {
	*peakEWMAPolicy
}

func (p *fullScanPeakEWMAPolicy) Select(candidates []Backend) (Backend, bool) {
	return p.selectAt(candidates, time.Now())
}

func (p *fullScanPeakEWMAPolicy) selectAt(candidates []Backend, now time.Time) (Backend, bool) {
	if len(candidates) == 0 {
		return Backend{}, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	var chosen Backend
	var minimum float64
	for _, backend := range candidates {
		count, ok := p.tracker.InFlight(backend.ID)
		if !ok {
			return Backend{}, false
		}
		score := p.score(backend.ID, count, now)
		if chosen.ID == "" || score < minimum {
			chosen, minimum = backend, score
		}
	}
	if estimate := p.latency[chosen.ID]; estimate != nil && now.After(estimate.assignedAt) {
		estimate.assignedAt = now
	}
	return chosen, true
}
