package orderapi

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"golang.org/x/time/rate"
)

// Limiter decides whether one more request may enter. Switchable so the
// "local vs distributed rate limiting" experiment is a config change:
//
//	RATE_LIMIT_MODE=local  token bucket in each instance's memory (default)
//	RATE_LIMIT_MODE=redis  one global counter in Redis shared by all instances
//	RATE_LIMIT_MODE=off    no limit (baseline / find the breaking point)
type Limiter interface {
	Allow(ctx context.Context) bool
	Mode() string
}

// NewLimiter builds the limiter for mode. rps/burst mean "per instance" for
// local and "for the whole cluster" for redis.
func NewLimiter(mode string, rps float64, burst int, store *Store) (Limiter, error) {
	switch mode {
	case "", "local":
		return &localLimiter{rate.NewLimiter(rate.Limit(rps), burst)}, nil
	case "redis":
		return &redisLimiter{store: store, perSecond: int64(rps), now: time.Now}, nil
	case "off":
		return offLimiter{}, nil
	}
	return nil, fmt.Errorf("unknown RATE_LIMIT_MODE %q (want local, redis or off)", mode)
}

// localLimiter: zero network cost, but N instances admit N x rps in total,
// and an uneven ALB split makes the real total drift.
type localLimiter struct{ l *rate.Limiter }

func (l *localLimiter) Allow(context.Context) bool { return l.l.Allow() }
func (l *localLimiter) Mode() string               { return "local" }

// redisLimiter: fixed one-second window, INCR ratelimit:<unix_second>.
// Exact cluster-wide total, at the price of one extra Redis round trip per
// request and load on the same Redis that holds the stock.
type redisLimiter struct {
	store     *Store
	perSecond int64
	now       func() time.Time // time.Now; tests pin it so a run can't straddle a second
}

func (l *redisLimiter) Mode() string { return "redis" }

func (l *redisLimiter) Allow(ctx context.Context) bool {
	sec := l.now().Unix()
	n, err := l.store.IncrWindow(ctx, RateKey(strconv.FormatInt(sec, 10)), 2*time.Second)
	if err != nil {
		// Fail open: if Redis is down the idempotency check right after this
		// fails too and returns 503, so letting the request through costs nothing.
		return true
	}
	return n <= l.perSecond
}

type offLimiter struct{}

func (offLimiter) Allow(context.Context) bool { return true }
func (offLimiter) Mode() string               { return "off" }
