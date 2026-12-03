package throttled

import (
	"context"
	"fmt"
	"math"
	"time"
)

const (
	// Maximum number of times to retry SetIfNotExists/CompareAndSwap operations
	// before returning an error.
	maxCASAttempts = 10
)

// A RateLimiterCtx manages limiting the rate of actions by key.
type RateLimiterCtx interface {
	// RateLimitCtx checks whether a particular key has exceeded a rate
	// limit. It also returns a RateLimitResult to provide additional
	// information about the state of the RateLimiter.
	//
	// If the rate limit has not been exceeded, the underlying storage
	// is updated by the supplied quantity. If recordUsageOverages is true,
	// the storage is updated even when the rate limit is exceeded. For
	// example, a quantity of
	// 1 might be used to rate limit a single request while a greater
	// quantity could rate limit based on the size of a file upload in
	// megabytes. If quantity is 0, no update is performed allowing
	// you to "peek" at the state of the RateLimiter for a given key.
	RateLimitCtx(ctx context.Context, key string, quantity int, recordUsageOverages bool) (bool, RateLimitResult, error)
}

// RateLimitResult represents the state of the RateLimiter for a
// given key at the time of the query. This state can be used, for
// example, to communicate information to the client via HTTP
// headers. Negative values indicate that the attribute is not
// relevant to the implementation or state.
type RateLimitResult struct {
	// Limit is the maximum number of requests that could be permitted
	// instantaneously for this key starting from an empty state. For
	// example, if a rate limiter allows 10 requests per second per
	// key, Limit would always be 10.
	Limit int

	// Remaining is the maximum number of requests that could be
	// permitted instantaneously for this key given the current
	// state. For example, if a rate limiter allows 10 requests per
	// second and has already received 6 requests for this key this
	// second, Remaining would be 4.
	Remaining int

	// ResetAfter is the time until the RateLimiter returns to its
	// initial state for a given key. For example, if a rate limiter
	// manages requests per second and received one request 200ms ago,
	// Reset would return 800ms. You can also think of this as the time
	// until Limit and Remaining will be equal.
	ResetAfter time.Duration

	// RetryAfter is the time until the next request will be permitted.
	// It should be -1 unless the rate limit has been exceeded.
	RetryAfter time.Duration
}

type limitResult struct {
	limited bool
}

func (r *limitResult) Limited() bool { return r.limited }

type rateLimitResult struct {
	limitResult

	limit, remaining  int
	reset, retryAfter time.Duration
}

func (r *rateLimitResult) Limit() int                { return r.limit }
func (r *rateLimitResult) Remaining() int            { return r.remaining }
func (r *rateLimitResult) Reset() time.Duration      { return r.reset }
func (r *rateLimitResult) RetryAfter() time.Duration { return r.retryAfter }

// Rate describes a frequency of an activity such as the number of requests
// allowed per minute.
type Rate struct {
	period float64 // Nanoseconds between equally spaced requests, including fractions
	count  int     // Used internally for deprecated `RateLimit` interface only
}

// RateQuota describes the number of requests allowed per time period.
// MaxRate specified the maximum sustained rate of requests and must
// be greater than zero. MaxBurst defines the number of requests that
// will be allowed to exceed the rate in a single burst and must be
// greater than or equal to zero.
//
// Rate{PerSec(1), 0} would mean that after each request, no more
// requests will be permitted for that client for one second.
// Rate{PerSec(2), 0} permits one request per 0.5 seconds rather than
// two requests in one second. In practice, you probably want to set
// MaxBurst >0 to provide some flexibility to clients that only need
// to make a handful of requests. In fact a MaxBurst of zero will
// *never* permit a request with a quantity greater than one because
// it will immediately exceed the limit.
type RateQuota struct {
	MaxRate  Rate
	MaxBurst int
}

// PerSec represents a number of requests per second.
func PerSec(n int) Rate { return PerDuration(n, time.Second) }

// PerMin represents a number of requests per minute.
func PerMin(n int) Rate { return PerDuration(n, time.Minute) }

// PerHour represents a number of requests per hour.
func PerHour(n int) Rate { return PerDuration(n, time.Hour) }

// PerDay represents a number of requests per day.
func PerDay(n int) Rate { return PerDuration(n, 24*time.Hour) }

// PerDuration represents a number of requests per provided duration.
func PerDuration(n int, d time.Duration) Rate { return Rate{float64(d) / float64(n), n} }

// GCRARateLimiterCtx is a RateLimiter that users the generic cell-rate
// algorithm. The algorithm has been slightly modified from its usual
// form to support limiting with an additional quantity parameter, such
// as for limiting the number of bytes uploaded.
type GCRARateLimiterCtx struct {
	limit int

	// Think of the DVT as our flexibility:
	// How far can you deviate from the nominal equally spaced schedule?
	// If you like leaky buckets, think about it as the size of your bucket.
	delayVariationToleranceNs float64

	// Think of the emission interval as the time between events
	// in the nominal equally spaced schedule. If you like leaky buckets,
	// think of it as how frequently the bucket leaks one unit.
	emissionIntervalNs float64

	store GCRAStoreCtx

	// Maximum number of times to retry SetIfNotExists/CompareAndSwap operations
	// before returning an error.
	maxCASAttemptsLimit int
}

// NewGCRARateLimiterCtx creates a GCRARateLimiterCtx. quota.Count defines
// the maximum number of requests permitted in an instantaneous burst
// and quota.Count / quota.Period defines the maximum sustained
// rate. For example, PerMin(60) permits 60 requests instantly per key
// followed by one request per second indefinitely whereas PerSec(1)
// only permits one request per second with no tolerance for bursts.
func NewGCRARateLimiterCtx(st GCRAStoreCtx, quota RateQuota) (*GCRARateLimiterCtx, error) {
	if quota.MaxBurst < 0 || quota.MaxBurst+1 <= 0 {
		return nil, fmt.Errorf("invalid RateQuota %#v; MaxBurst must be greater than zero", quota)
	}
	if quota.MaxRate.period <= 0 || math.IsNaN(quota.MaxRate.period) || math.IsInf(quota.MaxRate.period, 0) {
		return nil, fmt.Errorf("invalid RateQuota %#v; MaxRate must be greater than zero", quota)
	}
	tolerance := quota.MaxRate.period * float64(quota.MaxBurst+1)
	if tolerance >= 1<<63 {
		return nil, fmt.Errorf("invalid RateQuota %#v; burst interval exceeds time.Duration", quota)
	}

	return &GCRARateLimiterCtx{
		delayVariationToleranceNs: tolerance,
		emissionIntervalNs:        quota.MaxRate.period,
		limit:                     quota.MaxBurst + 1,
		store:                     st,
		maxCASAttemptsLimit:       maxCASAttempts,
	}, nil
}

// SetMaxCASAttemptsLimit allows you to set the maxCASAttempts limit. This is set to 10
// be default.
func (g *GCRARateLimiterCtx) SetMaxCASAttemptsLimit(limit int) {
	g.maxCASAttemptsLimit = limit
}

// RateLimitCtx checks whether a particular key has exceeded a rate
// limit. It also returns a RateLimitResult to provide additional
// information about the state of the RateLimiter.
//
// If the rate limit has not been exceeded, the underlying storage is
// updated by the supplied quantity. If recordUsageOverages is true, the
// storage is updated even when the rate limit is exceeded. For example, a
// quantity of 1
// might be used to rate limit a single request while a greater
// quantity could rate limit based on the size of a file upload in
// megabytes. If quantity is 0, no update is performed allowing you
// to "peek" at the state of the RateLimiter for a given key.
func (g *GCRARateLimiterCtx) RateLimitCtx(ctx context.Context, key string, quantity int, recordUsageOverages bool) (bool, RateLimitResult, error) {
	var tat, newTat, now time.Time
	var ttl time.Duration
	rlc := RateLimitResult{Limit: g.limit, RetryAfter: -1}
	limited := false
	increment := float64(quantity) * g.emissionIntervalNs
	if increment >= 1<<63 || increment < -(1<<63) {
		return false, rlc, fmt.Errorf("quantity %d produces an increment outside time.Duration", quantity)
	}

	i := 0
	for {
		var err error
		var tatVal int64
		var updated bool

		// tat refers to the theoretical arrival time that would be expected
		// from equally spaced requests at exactly the rate limit.
		tatVal, now, err = g.store.GetWithTime(ctx, key)
		if err != nil {
			return false, rlc, err
		}

		if tatVal == -1 {
			tat = now
		} else {
			tat = time.Unix(0, tatVal)
		}

		baseTat := tat
		if now.After(tat) {
			baseTat = now
		}
		delay := float64(baseTat.Sub(now)) + increment
		// time.Duration can only hold up to nanosecond precision.
		// Round up fractional nanoseconds to 1ns so sub-nanosecond charges don't disappear.
		newTat = baseTat.Add(time.Duration(math.Ceil(increment)))

		// Block the request if the next permitted time is in the future
		if diff := delay - g.delayVariationToleranceNs; diff > 0 || quantity > g.limit {
			if quantity <= g.limit {
				rlc.RetryAfter = time.Duration(math.Ceil(diff))
				ttl = tat.Sub(now)
			}
			limited = true
			if !recordUsageOverages {
				break
			}
		}

		ttl = newTat.Sub(now)
		// A quantity of 0 is a read-only peek.
		if quantity == 0 {
			break
		}

		if tatVal == -1 {
			updated, err = g.store.SetIfNotExistsWithTTL(ctx, key, newTat.UnixNano(), ttl)
		} else {
			updated, err = g.store.CompareAndSwapWithTTL(ctx, key, tatVal, newTat.UnixNano(), ttl)
		}

		if err != nil {
			return false, rlc, err
		}
		if updated {
			break
		}

		// The redis update lost a race. Try again.
		i++
		if i >= g.maxCASAttemptsLimit {
			return false, rlc, fmt.Errorf(
				"Failed to store updated rate limit data for key %s after %d attempts",
				key, i,
			)
		}
		// We'll recheck quota in the next attempt. Even if it was blocked in this attempt,
		// it might be allowed in the next attempt.
		// Reset the `limited` and `RetryAfter` fields that point to a blocked request.
		limited = false
		rlc.RetryAfter = -1
	}

	next := g.delayVariationToleranceNs - float64(ttl)
	if next > -g.emissionIntervalNs {
		remaining := next / g.emissionIntervalNs
		if remaining >= float64(g.limit) {
			rlc.Remaining = g.limit
		} else {
			rlc.Remaining = int(remaining)
		}
	}
	rlc.ResetAfter = ttl

	return limited, rlc, nil
}
