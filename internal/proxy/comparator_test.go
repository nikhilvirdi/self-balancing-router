package proxy

import (
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nikhilvirdi/self-balancing-router/internal/config"
	"github.com/nikhilvirdi/self-balancing-router/internal/telemetry"
)

func testMeanPending(t *testing.T, registry *Registry, size int, penalty float64) (*banditPolicy[windowedArmState], *requestTracker, *slidingWindowUCB) {
	t.Helper()
	backends := registry.Snapshot()
	tracker := newRequestTracker(backends)
	p, err := newRoutingPolicy(config.ProxyConfig{Policy: config.PolicySlidingWindowMeanPending,
		MABLatencyScale: time.Second, MABSWWindow: size, MABPendingPenalty: penalty}, backends, tracker)
	if err != nil {
		t.Fatal(err)
	}
	bandit := p.(*banditPolicy[windowedArmState])
	return bandit, tracker, bandit.algorithm.(*meanPendingWindow).slidingWindowUCB
}

func TestMeanPendingScores(t *testing.T) {
	for _, tt := range []struct {
		name    string
		penalty float64
		loads   [2]int
		means   [2]float64
		want    int
	}{
		{"default", .05, [2]int{3, 0}, [2]float64{.85, .65}, 0},
		{"penalty", .05, [2]int{5, 0}, [2]float64{.85, .65}, 1},
		{"negative scores", 1, [2]int{5, 4}, [2]float64{.85, .65}, 1},
		{"tie", .5, [2]int{1, 1}, [2]float64{.5, .5}, 0},
		{"zero ranks means", 0, [2]int{5, 0}, [2]float64{.85, .65}, 0},
		{"overflow ordering", math.MaxFloat64, [2]int{3, 2}, [2]float64{.85, .65}, 1},
		{"equal extreme loads", math.MaxFloat64, [2]int{2, 2}, [2]float64{.65, .85}, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newTestRegistry(t, "a", "b")
			p, tracker, _ := testMeanPending(t, r, 1000, tt.penalty)
			for i, backend := range r.Snapshot() {
				p.arms[backend.ID] = windowedArmState{ucb1State: ucb1State{rewardSum: 100 * tt.means[i], observations: 100}}
				for range tt.loads[i] {
					tracker.begin(backend.ID)
				}
			}
			assertSelection(t, p, r.Eligible(), r.Eligible()[tt.want], true)
			var trace telemetry.BanditDecision
			got, ok := p.selectDiagnostic(r.Eligible(), &trace)
			if !ok || got.ID != r.Eligible()[tt.want].ID || trace.Reason != "maximum_mean" || trace.ExplorationBonus == nil || *trace.ExplorationBonus != 0 {
				t.Fatalf("selection %+v, trace %+v", got, trace)
			}
			for i, arm := range trace.Arms {
				want := min(math.MaxFloat64, tt.penalty*float64(tt.loads[i]))
				if math.Abs(arm.Score-tt.means[i]) > 1e-12 || arm.Score != arm.Mean || arm.Pending == nil ||
					arm.Pending.Count != tt.loads[i] || arm.Pending.Penalty != want || arm.Pending.AdjustedScore != arm.Score-want ||
					math.IsInf(arm.Pending.AdjustedScore, 0) || math.IsNaN(arm.Pending.AdjustedScore) {
					t.Fatalf("arm %+v pending %+v", arm, arm.Pending)
				}
			}
		})
	}
}

func TestMeanPendingRemovesOnlyObservedBonus(t *testing.T) {
	r := newTestRegistry(t, "a", "b")
	mean, mt, mw := testMeanPending(t, r, 101, 0)
	parent, pt, pw := testPendingWindow(t, r, 101, 0)
	for i := range 101 {
		id, duration := "a", time.Second/9
		if i == 100 {
			id, duration = "b", time.Second
		}
		o := newTestObservation(id, time.Unix(100, int64(101-i)), duration, UpstreamResponse, 200)
		mean.observe(o)
		parent.observe(o)
	}
	if !reflect.DeepEqual(mean.arms, parent.arms) || !slices.Equal(mw.window, pw.window) || !slices.Equal(mt.Snapshot(), pt.Snapshot()) {
		t.Fatal("shared feedback state diverged")
	}
	var m, p telemetry.BanditDecision
	ms, _ := mean.selectDiagnostic(r.Eligible(), &m)
	ps, _ := parent.selectDiagnostic(r.Eligible(), &p)
	if ms.ID != "a" || ps.ID != "b" {
		t.Fatalf("mean/parent chose %s/%s, want a/b", ms.ID, ps.ID)
	}
	for i, arm := range m.Arms {
		other := p.Arms[i]
		bonus := math.Sqrt(2 * math.Log(101) / arm.Count)
		if arm.Count != other.Count || arm.Mean != other.Mean || arm.Pending.Count != other.Pending.Count || math.Abs(other.Score-arm.Score-bonus) > 1e-12 {
			t.Fatalf("unexpected score difference: %+v versus %+v", arm, other)
		}
	}
}

func TestMeanPendingFeedbackWindowParity(t *testing.T) {
	for _, n := range []int{1, 3, 5} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			r := newTestRegistry(t, []string{"a", "b", "c", "d", "e"}[:n]...)
			mean, mt, mw := testMeanPending(t, r, 3, .05)
			parent, pt, pw := testPendingWindow(t, r, 3, .05)
			pending := []Observation{}
			for i := range 80 {
				id := r.Snapshot()[i%n].ID
				mt.begin(id)
				pt.begin(id)
				o := newTestObservation(id, time.Unix(100, int64(80-i)), time.Duration(i%13)*time.Millisecond, UpstreamResponse, 200)
				switch i % 8 {
				case 0:
					o.Outcome = Canceled
				case 1:
					o.Outcome = Interrupted
				case 2:
					o.UpstreamStatus = 302
				case 3:
					o.UpstreamStatus = 400
				case 4:
					o.UpstreamStatus = 503
				case 5:
					o.Outcome, o.UpstreamStatus = TransportFailure, 0
				case 6:
					o.Outcome, o.UpstreamStatus = UpstreamTimeout, 0
				}
				pending = append(pending, o)
				if len(pending) > 2 {
					o = pending[len(pending)-1]
					pending = pending[:len(pending)-1]
					for _, tracker := range []*requestTracker{mt, pt} {
						tracker.finish(tracker.byID[o.BackendID])
					}
					mr, ma := mean.applyFeedback(o)
					pr, pa := parent.applyFeedback(o)
					if mr != pr || ma != pa {
						t.Fatal("feedback eligibility/reward differs")
					}
				}
				if !reflect.DeepEqual(mean.arms, parent.arms) || !slices.Equal(mw.window, pw.window) || mw.next != pw.next || !slices.Equal(mt.Snapshot(), pt.Snapshot()) {
					t.Fatalf("state differs after step %d", i)
				}
			}
			for _, o := range pending {
				mt.finish(mt.byID[o.BackendID])
				pt.finish(pt.byID[o.BackendID])
				mean.observe(o)
				parent.observe(o)
			}
			if !reflect.DeepEqual(mean.arms, parent.arms) || !slices.Equal(mw.window, pw.window) || len(mw.window) != 3 {
				t.Fatal("terminal history differs")
			}
			for _, b := range r.Snapshot() {
				assertInFlight(t, mt, b.ID, 0)
			}
		})
	}
}

func TestMeanPendingColdForgottenAndHealth(t *testing.T) {
	for _, n := range []int{1, 3, 5} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			r := newTestRegistry(t, []string{"a", "b", "c", "d", "e"}[:n]...)
			p, tracker, window := testMeanPending(t, r, 1, .05)
			for _, b := range r.Snapshot() {
				assertSelection(t, p, r.Eligible(), b, true)
				tracker.begin(b.ID)
			}
			assertSelection(t, p, r.Eligible(), r.Eligible()[0], true)
			p.observe(newTestObservation("a", time.Unix(100, 0), time.Second, UpstreamResponse, 200))
			assertSelection(t, p, r.Eligible(), r.Eligible()[0], true)
			for _, b := range r.Snapshot() {
				setHealth(t, r, b.ID, Unhealthy)
			}
			assertSelection(t, p, r.Eligible(), Backend{}, false)
			if n > 1 {
				p.observe(newTestObservation("b", time.Unix(90, 0), 0, UpstreamResponse, 200))
				assertWindowArm(t, p, "a", 0, 0)
			}
			setHealth(t, r, "a", Unknown)
			tracker.finish(0)
			a, _ := r.Lookup("a")
			assertSelection(t, p, r.Eligible(), a, true)
			if len(window.window) != 1 {
				t.Fatal("window lost on health transition")
			}
		})
	}
}

func TestComparatorConfiguration(t *testing.T) {
	for _, name := range []config.ProxyPolicy{config.PolicySlidingWindowMeanPending, config.PolicyFullScanPeakEWMA} {
		t.Run(string(name), func(t *testing.T) {
			cfg, err := config.LoadProxy(func(k string) (string, bool) { return string(name), k == "SBR_PROXY_POLICY" })
			if err != nil || cfg.Policy != name || cfg.MABPendingPenalty != .05 || cfg.MABSWWindow != 1000 || cfg.MABLatencyScale != 100*time.Millisecond {
				t.Fatalf("config %+v, %v", cfg, err)
			}
			backends := []Backend{{ID: "a"}}
			if _, err := newRoutingPolicy(cfg, backends, newRequestTracker(backends)); err != nil {
				t.Fatal(err)
			}
			invalid := []config.ProxyConfig{}
			if name == config.PolicySlidingWindowMeanPending {
				for _, v := range []float64{-1, math.NaN(), math.Inf(1), math.Inf(-1)} {
					c := cfg
					c.MABPendingPenalty = v
					invalid = append(invalid, c)
				}
				for _, v := range []int{0, -1} {
					c := cfg
					c.MABSWWindow = v
					invalid = append(invalid, c)
				}
				c := cfg
				c.MABLatencyScale = 0
				invalid = append(invalid, c)
			} else {
				c := cfg
				c.PeakEWMADecay = 0
				invalid = append(invalid, c)
				c = cfg
				c.PeakEWMAInitialRTT = -1
				invalid = append(invalid, c)
			}
			for _, c := range invalid {
				if _, err := newRoutingPolicy(c, backends, newRequestTracker(backends)); err == nil {
					t.Fatalf("accepted %+v", c)
				}
			}
			values := map[string]string{
				"SBR_PROXY_POLICY": string(name), "SBR_PROXY_MAB_SW_WINDOW": "17",
				"SBR_PROXY_MAB_PENDING_PENALTY": "0", "SBR_PROXY_MAB_LATENCY_SCALE": "250ms",
				"SBR_PROXY_PEAK_EWMA_DECAY": "8s", "SBR_PROXY_PEAK_EWMA_INITIAL_RTT": "7ms",
			}
			load := func() (config.ProxyConfig, error) {
				return config.LoadProxy(func(key string) (string, bool) { value, ok := values[key]; return value, ok })
			}
			cfg, err = load()
			if err != nil || cfg.MABSWWindow != 17 || cfg.MABPendingPenalty != 0 || cfg.MABLatencyScale != 250*time.Millisecond ||
				cfg.PeakEWMADecay != 8*time.Second || cfg.PeakEWMAInitialRTT != 7*time.Millisecond {
				t.Fatalf("overrides %+v: %v", cfg, err)
			}
			for _, key := range []string{"SBR_PROXY_MAB_SW_WINDOW", "SBR_PROXY_MAB_PENDING_PENALTY", "SBR_PROXY_MAB_LATENCY_SCALE", "SBR_PROXY_PEAK_EWMA_DECAY", "SBR_PROXY_PEAK_EWMA_INITIAL_RTT"} {
				old := values[key]
				values[key] = "invalid"
				if _, err := load(); err == nil || !strings.Contains(err.Error(), key) {
					t.Fatalf("invalid %s: %v", key, err)
				}
				values[key] = old
			}
		})
	}
}

func TestFullScanPeakEWMAScoresAndSampling(t *testing.T) {
	now := time.Unix(100, 0)
	for _, n := range []int{0, 1, 3, 5, 7} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ids := []string{"a", "b", "c", "d", "e", "f", "g"}[:n]
			r := newTestRegistry(t, ids...)
			tracker := newRequestTracker(r.Snapshot())
			cfg := config.ProxyConfig{P2CSeed: 42, PeakEWMADecay: 10 * time.Second, PeakEWMAInitialRTT: 10 * time.Millisecond}
			p := &fullScanPeakEWMAPolicy{newPeakEWMAState(cfg, tracker, now)}
			if p.p2cSampler != nil {
				t.Fatal("full scan constructed a sampler")
			}
			if n == 0 {
				if _, ok := p.selectAt(r.Eligible(), now); ok {
					t.Fatal("empty selection")
				}
				return
			}
			if b, ok := p.selectAt(r.Eligible(), now); !ok || b.ID != ids[0] {
				t.Fatalf("cold tie selected %+v", b)
			}
			for i, b := range r.Snapshot() {
				p.observe(successfulSample(b.ID, now, time.Duration(n-i)*time.Millisecond))
			}
			if b, ok := p.selectAt(r.Eligible(), now); !ok || b.ID != ids[n-1] {
				t.Fatalf("minimum outside prefix not selected: %+v", b)
			}
			for range n {
				tracker.begin(ids[n-1])
			}
			want := ids[0]
			best := math.Inf(1)
			for _, b := range r.Eligible() {
				count, _ := tracker.InFlight(b.ID)
				score := p.score(b.ID, count, now)
				if score < best {
					want, best = b.ID, score
				}
			}
			if b, _ := p.selectAt(r.Eligible(), now); b.ID != want {
				t.Fatalf("pending score selected %s, want %s", b.ID, want)
			}
			for _, b := range r.Snapshot() {
				setHealth(t, r, b.ID, Unhealthy)
			}
			if _, ok := p.selectAt(r.Eligible(), now); ok {
				t.Fatal("unhealthy selected")
			}
			setHealth(t, r, ids[n-1], Unknown)
			if b, _ := p.selectAt(r.Eligible(), now); b.ID != ids[n-1] {
				t.Fatal("recovery lost eligibility")
			}
		})
	}
	backends := newTestRegistry(t, "a", "b", "c").Eligible()
	cfg := config.ProxyConfig{P2CSeed: 42, PeakEWMADecay: 10 * time.Second, PeakEWMAInitialRTT: 10 * time.Millisecond}
	sampled := newPeakEWMAPolicy(cfg, newRequestTracker(backends), now)
	full := &fullScanPeakEWMAPolicy{newPeakEWMAState(cfg, newRequestTracker(backends), now)}
	i, j := referenceP2CPair(rand.New(rand.NewPCG(42, 0)), 3)
	best := 3 - i - j
	for k, b := range backends {
		d := 10 * time.Millisecond
		if k == best {
			d = time.Millisecond
		}
		sampled.observe(successfulSample(b.ID, now, d))
		full.observe(successfulSample(b.ID, now, d))
	}
	s, _ := sampled.selectAt(backends, now)
	f, _ := full.selectAt(backends, now)
	if f.ID != backends[best].ID || s.ID == f.ID {
		t.Fatalf("sampled/full=%s/%s; omitted best=%s", s.ID, f.ID, backends[best].ID)
	}
}

func TestFullScanPeakEWMAEstimatorParity(t *testing.T) {
	now := time.Unix(100, 0)
	backends := newTestRegistry(t, "a", "b").Eligible()
	cfg := config.ProxyConfig{P2CSeed: 42, PeakEWMADecay: 10 * time.Second, PeakEWMAInitialRTT: 10 * time.Millisecond}
	parent := newPeakEWMAPolicy(cfg, newRequestTracker(backends), now)
	full := &fullScanPeakEWMAPolicy{newPeakEWMAState(cfg, newRequestTracker(backends), now)}
	observations := []Observation{
		successfulSample("a", now, 4*time.Millisecond), successfulSample("a", now.Add(time.Second), 100*time.Millisecond),
		successfulSample("a", now.Add(11*time.Second), 10*time.Millisecond), successfulSample("a", now.Add(5*time.Second), time.Second),
		successfulSample("b", time.Time{}, time.Second), successfulSample("b", now, -time.Millisecond), successfulSample("b", now, 0),
		successfulSample("missing", now, time.Second), successfulSample("b", now.Add(time.Second), math.MaxInt64),
	}
	for _, outcome := range []Outcome{Canceled, Interrupted, TransportFailure, UpstreamTimeout} {
		o := successfulSample("a", now.Add(time.Hour), time.Hour)
		o.Outcome = outcome
		observations = append(observations, o)
	}
	for _, status := range []int{302, 400, 500, 503} {
		o := successfulSample("a", now.Add(time.Hour), time.Hour)
		o.UpstreamStatus = status
		observations = append(observations, o)
	}
	for _, o := range observations {
		parent.observe(o)
		full.observe(o)
		if !reflect.DeepEqual(parent.latency, full.latency) {
			t.Fatalf("estimator state differs for %+v", o)
		}
		for _, at := range []time.Time{now, now.Add(2 * cfg.PeakEWMADecay), now.Add(900 * cfg.PeakEWMADecay)} {
			for _, count := range []int{0, 1, math.MaxInt} {
				for _, id := range []string{"a", "b", "missing"} {
					got, want := full.score(id, count, at), parent.score(id, count, at)
					if got != want || math.IsNaN(got) || math.IsInf(got, 0) || got <= 0 {
						t.Fatalf("score %g, want %g", got, want)
					}
				}
			}
		}
	}
	before := *full.latency["b"]
	selected, _ := full.selectAt(backends, now.Add(1000*cfg.PeakEWMADecay))
	if selected.ID != "a" || *full.latency["b"] != before || full.latency["a"].assignedAt != now.Add(1000*cfg.PeakEWMADecay) {
		t.Fatal("assignment timestamp changed wrong estimator")
	}
	if _, ok := full.selectAt([]Backend{{ID: "not-tracked"}}, now); ok {
		t.Fatal("untracked selection accepted")
	}
}

func TestComparatorConcurrentFeedback(t *testing.T) {
	for _, name := range []config.ProxyPolicy{config.PolicySlidingWindowMeanPending, config.PolicyFullScanPeakEWMA} {
		t.Run(string(name), func(t *testing.T) {
			backends := newTestRegistry(t, "a", "b", "c").Eligible()
			tracker := newRequestTracker(backends)
			cfg, err := config.LoadProxy(func(k string) (string, bool) { return string(name), k == "SBR_PROXY_POLICY" })
			if err != nil {
				t.Fatal(err)
			}
			p, err := newRoutingPolicy(cfg, backends, tracker)
			if err != nil {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			for i := range 96 {
				wg.Go(func() {
					b, ok := p.Select(backends)
					if !ok {
						t.Error("selection failed")
						return
					}
					index, _ := tracker.begin(b.ID)
					p.(observingPolicy).observe(newTestObservation(b.ID, time.Unix(100, int64(96-i)), time.Millisecond, UpstreamResponse, http.StatusOK))
					tracker.finish(index)
				})
			}
			wg.Wait()
			for _, b := range backends {
				assertInFlight(t, tracker, b.ID, 0)
			}
			if p, ok := p.(*banditPolicy[windowedArmState]); ok {
				var n uint64
				for _, state := range p.arms {
					n += state.observations
				}
				if n != 96 {
					t.Fatalf("feedback count %d", n)
				}
			}
		})
	}
}
