package proxy

import "github.com/nikhilvirdi/self-balancing-router/internal/telemetry"

type meanPendingWindow struct {
	*pendingSlidingWindowUCB
}

func (a *meanPendingWindow) Select(arms []banditArm[windowedArmState]) (Backend, bool) {
	return a.selectDiagnostic(arms, nil)
}

func (a *meanPendingWindow) selectDiagnostic(arms []banditArm[windowedArmState], trace *telemetry.BanditDecision) (Backend, bool) {
	if trace != nil {
		trace.ExplorationBonus = new(float64)
	}
	// Cold and forgotten arms still use the shared pending-aware exploration rules.
	backend, ok := a.selectPending(arms, trace, func(state windowedArmState, tracing bool) ucbArmScore {
		count := float64(state.observations)
		sum := min(count, max(0, state.rewardSum+state.correction))
		var mean float64
		if count > 0 {
			mean = sum / count
		}
		return armDiagnostic(sum, count, mean, count > 0, tracing)
	})
	if trace != nil && trace.Reason == "maximum_ucb" {
		trace.Reason = "maximum_mean"
	}
	return backend, ok
}
