package vkparasite

import (
	"context"
	"sync"
	"time"

	HC "github.com/sagernet/sing-box/common/hydracore"
	callvk "github.com/sagernet/sing-box/transport/call/vk"
)

const (
	// Страховочный интервал публикации состояния транспорта: набор путей будит
	// цикл сам, поэтому тикер нужен только чтобы снимок не выглядел старым.
	healthHeartbeatPeriod = 5 * time.Second

	turnConcurrencyLimit   = 2
	dtlsConcurrencyLimit   = 4
	turnAllocationSpacing  = 250 * time.Millisecond
	transportDegradedLimit = 15 * time.Second
	transportFailureLimit  = 30 * time.Second
)

type transportSupervisor struct {
	turnGate chan struct{}
	dtlsGate chan struct{}
	turnMu   sync.Mutex
	lastTURN time.Time
}

var sharedTransportSupervisor = newTransportSupervisor()

func newTransportSupervisor() *transportSupervisor {
	return &transportSupervisor{
		turnGate: make(chan struct{}, turnConcurrencyLimit),
		dtlsGate: make(chan struct{}, dtlsConcurrencyLimit),
	}
}

func (s *transportSupervisor) reset() {
	s.turnMu.Lock()
	defer s.turnMu.Unlock()
	for len(s.turnGate) > 0 {
		<-s.turnGate
	}
	for len(s.dtlsGate) > 0 {
		<-s.dtlsGate
	}
	s.lastTURN = time.Time{}
}

func acquireSupervisorPermit(ctx context.Context, gate chan struct{}) (func(), error) {
	select {
	case gate <- struct{}{}:
		return func() { <-gate }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *transportSupervisor) acquireTURN(ctx context.Context) (func(), error) {
	release, err := acquireSupervisorPermit(ctx, s.turnGate)
	if err != nil {
		return nil, err
	}
	s.turnMu.Lock()
	wait := time.Until(s.lastTURN.Add(turnAllocationSpacing))
	s.turnMu.Unlock()
	if wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			release()
			return nil, ctx.Err()
		}
	}
	s.turnMu.Lock()
	s.lastTURN = time.Now()
	s.turnMu.Unlock()
	return release, nil
}

func (s *transportSupervisor) acquireDTLS(ctx context.Context) (func(), error) {
	return acquireSupervisorPermit(ctx, s.dtlsGate)
}

func transportFailure(err error) *HC.TransportFailure {
	if err == nil {
		return nil
	}
	if controlError, ok := callvk.AsControlPlaneError(err); ok {
		return &HC.TransportFailure{
			Stage: controlError.Stage, Kind: controlError.Kind, Code: controlError.Code,
			RetryAfterMS: controlError.RetryAfter.Milliseconds(), ChallengeID: controlError.ChallengeID,
			Domain: transportFailureDomain(controlError.Kind), Terminal: controlError.Terminal,
		}
	}
	return &HC.TransportFailure{Stage: "transport", Kind: "network", Code: "worker_failed", Domain: "NETWORK"}
}

func transportFailureDomain(kind string) string {
	switch kind {
	case "captcha", "anon_disabled":
		return "AUTH"
	case "credentials":
		return "CREDENTIALS"
	case "turn":
		return "TURN"
	case "dtls":
		return "DTLS"
	case "quic":
		return "QUIC"
	case "network":
		return "NETWORK"
	default:
		return "INTERNAL"
	}
}

// healthLoop публикует состояние транспорта по событиям, а не по опросу.
//
// Раньше это был тикер раз в секунду на всё время жизни клиента — 86 400
// пробуждений в сутки при том, что снимок меняется только когда меняется набор
// активных путей или причина последнего отказа. Теперь набор путей будит цикл
// сам, а тикер остаётся редким страховочным ударом: он обновляет ObservedAt,
// чтобы платформа не считала снимок просроченным.
func (c *Client) healthLoop() {
	ticker := time.NewTicker(healthHeartbeatPeriod)
	defer ticker.Stop()
	c.publishObservedHealth(time.Now())
	for {
		select {
		case now := <-ticker.C:
			c.publishObservedHealth(now)
		case <-c.healthWake:
			c.publishObservedHealth(time.Now())
		case <-c.ctx.Done():
			return
		}
	}
}

// wakeHealth просит цикл опубликовать снимок вне очереди. Сигнал сжимается до
// одного ожидающего: публикация всё равно берёт состояние целиком.
func (c *Client) wakeHealth() {
	select {
	case c.healthWake <- struct{}{}:
	default:
	}
}

func (c *Client) recordPathFailure(err error) *HC.TransportFailure {
	failure := transportFailure(err)
	c.lastFailure.Store(failure)
	c.wakeHealth()
	return failure
}

// healthSnapshot снимает текущее состояние пула путей. Платформа держит
// старт открытым, пока состояние не станет healthy или degraded, поэтому цикл
// обязан публиковать снимок в течение всего времени жизни клиента.
func (c *Client) healthSnapshot(now time.Time) HC.TransportHealthSnapshot {
	activePaths := int32(0)
	if c.relay != nil {
		activePaths = int32(c.relay.ActivePaths())
	}
	if activePaths > 0 {
		c.sawPath.Store(true)
	}
	health := HC.TransportHealthSnapshot{
		TransportTag: c.options.TransportTag,
		ActiveLanes:  activePaths,
		TotalLanes:   int32(c.options.Workers),
		ObservedAt:   now.UnixMilli(),
		Applicable:   true,
	}
	if c.relay != nil {
		health.QuicRttMillis = c.relay.SmoothedRTT().Milliseconds()
	}
	challenge := HC.CurrentRuntimeChallenge()
	if challenge == nil && c.sawChallenge.Load() {
		c.lastFailure.Store(nil)
		c.sawChallenge.Store(false)
	}
	// Read once, before the switch: two loads could disagree with each other.
	failure := c.lastFailure.Load()
	switch {
	case challenge != nil:
		c.sawChallenge.Store(true)
		health.State = HC.TransportStateWaitingUser
		health.Failure = &HC.TransportFailure{Stage: "vk_auth", Kind: "captcha", Code: "14", ChallengeID: challenge.ID, Domain: "AUTH"}
	case activePaths == int32(c.options.Workers):
		health.State = HC.TransportStateHealthy
	case activePaths > 0:
		health.State = HC.TransportStateDegraded
	case c.relay != nil && c.relay.initialPathsPending():
		// A fast first failure must not finish startup while sibling workers are
		// still making their initial attempts.
		health.State = HC.TransportStateStarting
	case failure != nil && (!c.sawPath.Load() || failure.Terminal):
		// A failure before any lane was ever up is a refusal, and the platform wants it at once
		// rather than at the end of the start deadline. Once lanes have been up, the same
		// retryable failure means the pool is rebuilding its paths: reporting Failed there is
		// what escalated an internal retry into a stopped tunnel.
		health.State = HC.TransportStateFailed
	case !c.sawPath.Load():
		// Первичный дозвон линий: это ещё старт, а не потеря транспорта.
		health.State = HC.TransportStateStarting
	default:
		health.State = HC.TransportStateRecovering
	}
	if health.Failure == nil && activePaths == 0 && health.State != HC.TransportStateHealthy {
		health.Failure = failure
	}
	return health
}

func (c *Client) publishObservedHealth(now time.Time) {
	// The client's own creation generation, not whatever is current at publish time:
	// close cancels contexts without waiting for the loop to notice, and a leftover
	// client must not publish its health under the generation of the runtime that
	// replaced it. PublishTransportHealth drops anything older than the current one.
	HC.PublishTransportHealth(c.runtimeGeneration, c.healthSnapshot(now))
}
