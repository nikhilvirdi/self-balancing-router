package proxy

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nikhilvirdi/self-balancing-router/internal/config"
)

type routingPolicy interface {
	// Select receives a read-only snapshot in configuration order.
	Select(candidates []Backend) (Backend, bool)
}

type observingPolicy interface {
	observe(Observation)
}

func newRoutingPolicy(cfg config.ProxyConfig, backends []Backend, tracker *requestTracker) (routingPolicy, error) {
	switch cfg.Policy {
	case config.PolicyFirstEligible:
		return firstEligiblePolicy{}, nil
	case config.PolicyRoundRobin:
		return &roundRobinPolicy{}, nil
	case config.PolicyLeastRequests:
		return leastRequestsPolicy{tracker: tracker}, nil
	case config.PolicyP2C:
		return &p2cPolicy{
			tracker:    tracker,
			p2cSampler: newP2CSampler(cfg.P2CSeed),
		}, nil
	case config.PolicyP2CPeakEWMA, config.PolicyFullScanPeakEWMA:
		if cfg.PeakEWMADecay <= 0 || cfg.PeakEWMAInitialRTT <= 0 {
			return nil, fmt.Errorf("peak EWMA decay and initial RTT must be positive")
		}
		if cfg.Policy == config.PolicyFullScanPeakEWMA {
			return &fullScanPeakEWMAPolicy{peakEWMAPolicy: newPeakEWMAState(cfg, tracker, time.Now())}, nil
		}
		return newPeakEWMAPolicy(cfg, tracker, time.Now()), nil
	case config.PolicyUCB1:
		return newBanditPolicy(backends, cfg.MABLatencyScale, &ucb1Algorithm{tracker: tracker})
	case config.PolicySlidingWindowUCB, config.PolicySlidingWindowUCBPending, config.PolicySlidingWindowMeanPending:
		if cfg.MABSWWindow <= 0 {
			return nil, fmt.Errorf("sliding-window UCB window must be positive")
		}
		window := &slidingWindowUCB{tracker: tracker, size: cfg.MABSWWindow}
		if cfg.Policy == config.PolicySlidingWindowUCBPending || cfg.Policy == config.PolicySlidingWindowMeanPending {
			penalty := cfg.MABPendingPenalty
			if penalty < 0 || math.IsNaN(penalty) || math.IsInf(penalty, 0) {
				return nil, fmt.Errorf("pending penalty must be finite and nonnegative")
			}
			pending := &pendingSlidingWindowUCB{slidingWindowUCB: window, penalty: penalty}
			if cfg.Policy == config.PolicySlidingWindowMeanPending {
				return newBanditPolicy(backends, cfg.MABLatencyScale, &meanPendingWindow{pendingSlidingWindowUCB: pending})
			}
			return newBanditPolicy(backends, cfg.MABLatencyScale, pending)
		}
		return newBanditPolicy(backends, cfg.MABLatencyScale, window)
	case config.PolicyDiscountedUCB:
		gamma := cfg.MABDiscountFactor
		if !(gamma > 0 && gamma < 1) {
			return nil, fmt.Errorf("discounted UCB factor must be strictly between 0 and 1")
		}
		return newBanditPolicy(backends, cfg.MABLatencyScale, &discountedUCB{tracker: tracker, gamma: gamma})
	default:
		return nil, fmt.Errorf("unsupported routing policy %q", cfg.Policy)
	}
}

type firstEligiblePolicy struct{}

func (firstEligiblePolicy) Select(candidates []Backend) (Backend, bool) {
	if len(candidates) == 0 {
		return Backend{}, false
	}
	return candidates[0], true
}

type roundRobinPolicy struct {
	cursor atomic.Uint64
}

func (p *roundRobinPolicy) Select(candidates []Backend) (Backend, bool) {
	if len(candidates) == 0 {
		return Backend{}, false
	}
	// Unsigned wraparound keeps the modulo index valid across overflow.
	index := p.cursor.Add(1) - 1
	return candidates[index%uint64(len(candidates))], true
}

type leastRequestsPolicy struct {
	tracker *requestTracker
}

func (p leastRequestsPolicy) Select(candidates []Backend) (Backend, bool) {
	if len(candidates) == 0 {
		return Backend{}, false
	}
	best := candidates[0]
	minimum, ok := p.tracker.InFlight(best.ID)
	if !ok {
		return Backend{}, false
	}
	for _, candidate := range candidates[1:] {
		count, ok := p.tracker.InFlight(candidate.ID)
		if !ok {
			return Backend{}, false
		}
		if count < minimum {
			best, minimum = candidate, count
		}
	}
	return best, true
}

type p2cPolicy struct {
	tracker *requestTracker
	*p2cSampler
}

func (p *p2cPolicy) Select(candidates []Backend) (Backend, bool) {
	switch len(candidates) {
	case 0:
		return Backend{}, false
	case 1:
		return candidates[0], true
	}
	i, j := p.sample(len(candidates))
	first, second := candidates[i], candidates[j]
	firstCount, firstOK := p.tracker.InFlight(first.ID)
	secondCount, secondOK := p.tracker.InFlight(second.ID)
	if !firstOK || !secondOK {
		return Backend{}, false
	}
	if secondCount < firstCount {
		return second, true
	}
	return first, true
}

type p2cSampler struct {
	mu  sync.Mutex
	rng *rand.Rand
}

func newP2CSampler(seed int64) *p2cSampler {
	return &p2cSampler{rng: rand.New(rand.NewPCG(uint64(seed), 0))}
}

func (s *p2cSampler) sample(n int) (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i, j := s.rng.IntN(n), s.rng.IntN(n-1)
	// Map the second draw onto every index except the first.
	if j >= i {
		j++
	}
	return i, j
}
