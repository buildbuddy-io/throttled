package throttled_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/throttled/throttled/v2"
	"github.com/throttled/throttled/v2/store/memstore"
)

const deniedStatus = 429

type testStore struct {
	store throttled.GCRAStoreCtx

	clock       time.Time
	failUpdates bool
}

func (ts *testStore) GetWithTime(ctx context.Context, key string) (int64, time.Time, error) {
	v, _, e := ts.store.GetWithTime(ctx, key)
	return v, ts.clock, e
}

func (ts *testStore) SetIfNotExistsWithTTL(ctx context.Context, key string, value int64, ttl time.Duration) (bool, error) {
	if ts.failUpdates {
		return false, nil
	}
	return ts.store.SetIfNotExistsWithTTL(ctx, key, value, ttl)
}

func (ts *testStore) CompareAndSwapWithTTL(ctx context.Context, key string, old, new int64, ttl time.Duration) (bool, error) {
	if ts.failUpdates {
		return false, nil
	}
	return ts.store.CompareAndSwapWithTTL(ctx, key, old, new, ttl)
}

func TestRateLimit(t *testing.T) {
	limit := 5
	rq := throttled.RateQuota{MaxRate: throttled.PerSec(1), MaxBurst: limit - 1}
	start := time.Unix(0, 0)
	cases := []struct {
		now               time.Time
		volume, remaining int
		reset, retry      time.Duration
		limited           bool
	}{
		// You can never make a request larger than the maximum
		0: {start, 6, 5, 0, -1, true},
		// Rate limit normal requests appropriately
		1:  {start, 1, 4, time.Second, -1, false},
		2:  {start, 1, 3, 2 * time.Second, -1, false},
		3:  {start, 1, 2, 3 * time.Second, -1, false},
		4:  {start, 1, 1, 4 * time.Second, -1, false},
		5:  {start, 1, 0, 5 * time.Second, -1, false},
		6:  {start, 1, 0, 5 * time.Second, time.Second, true},
		7:  {start.Add(3000 * time.Millisecond), 1, 2, 3000 * time.Millisecond, -1, false},
		8:  {start.Add(3100 * time.Millisecond), 1, 1, 3900 * time.Millisecond, -1, false},
		9:  {start.Add(4000 * time.Millisecond), 1, 1, 4000 * time.Millisecond, -1, false},
		10: {start.Add(8000 * time.Millisecond), 1, 4, 1000 * time.Millisecond, -1, false},
		11: {start.Add(9500 * time.Millisecond), 1, 4, 1000 * time.Millisecond, -1, false},
		// Zero-volume request just peeks at the state
		12: {start.Add(9500 * time.Millisecond), 0, 4, time.Second, -1, false},
		// High-volume request uses up more of the limit
		13: {start.Add(9500 * time.Millisecond), 2, 2, 3 * time.Second, -1, false},
		// Large requests cannot exceed limits
		14: {start.Add(9500 * time.Millisecond), 5, 2, 3 * time.Second, 3 * time.Second, true},
		// Requesting value larger than the maximum after some values have been added to store and state was reset by timeout
		15: {start.Add(15000 * time.Millisecond), 6, 5, 0, -1, true},
	}

	mst, err := memstore.NewCtx(0)
	if err != nil {
		t.Fatal(err)
	}
	st := testStore{store: mst}

	rl, err := throttled.NewGCRARateLimiterCtx(&st, rq)
	if err != nil {
		t.Fatal(err)
	}

	// Start the server
	for i, c := range cases {
		st.clock = c.now

		limited, result, err := rl.RateLimitCtx(context.Background(), "foo", c.volume, false /* recordUsageOverages */)
		if err != nil {
			t.Fatalf("%d: %#v", i, err)
		}

		if limited != c.limited {
			t.Errorf("%d: expected Limited to be %t but got %t", i, c.limited, limited)
		}

		if have, want := result.Limit, limit; have != want {
			t.Errorf("%d: expected Limit to be %d but got %d", i, want, have)
		}

		if have, want := result.Remaining, c.remaining; have != want {
			t.Errorf("%d: expected Remaining to be %d but got %d", i, want, have)
		}

		if have, want := result.ResetAfter, c.reset; have != want {
			t.Errorf("%d: expected ResetAfter to be %s but got %s", i, want, have)
		}

		if have, want := result.RetryAfter, c.retry; have != want {
			t.Errorf("%d: expected RetryAfter to be %d but got %d", i, want, have)
		}
	}
}

func TestRateLimit_RecordUsageOverages(t *testing.T) {
	mst, err := memstore.NewCtx(0)
	require.NoError(t, err)
	st := testStore{store: mst, clock: time.Unix(1000000000, 0), failUpdates: true}
	rl, err := throttled.NewGCRARateLimiterCtx(&st, throttled.RateQuota{MaxRate: throttled.PerSec(1), MaxBurst: 2})
	require.NoError(t, err)
	ctx := context.Background()

	// Peeks with a quantity of 0 must not attempt any writes.
	limited, _, err := rl.RateLimitCtx(ctx, "key", 0, false /* recordUsageOverages */)
	require.NoError(t, err)
	require.False(t, limited)
	st.failUpdates = false

	// A blocked request does not consume quota, so later requests still fit.
	limited, _, err = rl.RateLimitCtx(ctx, "allow-key", 6, false /* recordUsageOverages */)
	require.NoError(t, err)
	require.True(t, limited)
	limited, _, err = rl.RateLimitCtx(ctx, "allow-key", 1, false /* recordUsageOverages */)
	require.NoError(t, err)
	require.False(t, limited)

	// Overages are recorded, so later requests are blocked.
	for _, quantity := range []int{6, 2} {
		limited, _, err := rl.RateLimitCtx(ctx, "key", quantity, true /* recordUsageOverages */)
		require.NoError(t, err)
		require.True(t, limited)
	}
	value, _, err := mst.GetWithTime(ctx, "key")
	require.NoError(t, err)
	require.Equal(t, st.clock.Add(8*time.Second).UnixNano(), value)

	// Blocked requests and peeks leave the recorded overage unchanged, until it drains.
	st.clock = st.clock.Add(4 * time.Second)
	for _, quantity := range []int{0, 1} {
		limited, _, err = rl.RateLimitCtx(ctx, "key", quantity, false /* recordUsageOverages */)
		require.NoError(t, err)
		require.True(t, limited)
	}
	after, _, err := mst.GetWithTime(ctx, "key")
	require.NoError(t, err)
	require.Equal(t, value, after)
	st.clock = st.clock.Add(2 * time.Second)
	limited, _, err = rl.RateLimitCtx(ctx, "key", 1, false /* recordUsageOverages */)
	require.NoError(t, err)
	require.False(t, limited)
}

func TestRateLimitCustomPeriod(t *testing.T) {
	period := 10 * time.Millisecond
	rq := throttled.RateQuota{throttled.PerDuration(3, period), 0}
	mst, err := memstore.NewCtx(27)
	if err != nil {
		t.Fatal(err)
	}

	st := testStore{store: mst}
	rl, err := throttled.NewGCRARateLimiterCtx(&st, rq)
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 27; i++ {
		limited, _, err := rl.RateLimitCtx(context.Background(), "bar", 1, false /* recordUsageOverages */)
		if err != nil {
			t.Fatal(err)
		}

		if i != 0 && i%3 == 0 && !limited {
			t.Errorf("%d is expected to be limited", i)
		}

		if limited {
			time.Sleep(period)
		}
	}
}

func TestRateLimitUpdateFailures(t *testing.T) {
	rq := throttled.RateQuota{MaxRate: throttled.PerSec(1), MaxBurst: 1}
	mst, err := memstore.NewCtx(0)
	if err != nil {
		t.Fatal(err)
	}
	st := testStore{store: mst, failUpdates: true}
	rl, err := throttled.NewGCRARateLimiterCtx(&st, rq)
	if err != nil {
		t.Fatal(err)
	}

	if _, _, err := rl.RateLimitCtx(context.Background(), "foo", 1, false /* recordUsageOverages */); err == nil {
		t.Error("Expected limiting to fail when store updates fail")
	}
}

func TestRateLimitUpdateFailuresWithRetryLimitSetToTwo(t *testing.T) {
	rq := throttled.RateQuota{MaxRate: throttled.PerSec(1), MaxBurst: 1}
	mst, err := memstore.NewCtx(0)
	if err != nil {
		t.Fatal(err)
	}
	st := testStore{store: mst, failUpdates: true}
	rl, err := throttled.NewGCRARateLimiterCtx(&st, rq)
	if err != nil {
		t.Fatal(err)
	}

	rl.SetMaxCASAttemptsLimit(2)

	_, _, err = rl.RateLimit("foo", 1)
	if err == nil {
		t.Error("Expected limiting to fail when store updates fail")
	}
	assert.EqualError(t, err, "Failed to store updated rate limit data for key foo after 2 attempts")
}

func BenchmarkRateLimit(b *testing.B) {
	limit := 5
	rq := throttled.RateQuota{MaxRate: throttled.PerSec(1000), MaxBurst: limit - 1}
	mst, err := memstore.NewCtx(0)
	if err != nil {
		b.Fatal(err)
	}
	st := testStore{store: mst}

	rl, err := throttled.NewGCRARateLimiterCtx(&st, rq)
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, err = rl.RateLimitCtx(context.Background(), "foo", 1, false /* recordUsageOverages */)
	}
	_ = err
}

func TestRateLimit_SubNanosecondQuotaIncrements(t *testing.T) {
	// Each quota unit takes 0.01 ns to refill.
	mst, err := memstore.NewCtx(0)
	require.NoError(t, err)
	start := time.Unix(1000000000, 0)
	st := testStore{store: mst, clock: start}
	rl, err := throttled.NewGCRARateLimiterCtx(&st, throttled.RateQuota{
		MaxRate: throttled.PerDuration(100, time.Nanosecond), MaxBurst: 199,
	})
	require.NoError(t, err)
	ctx := context.Background()

	// Charging less than the limit should not be limited.
	for _, remaining := range []int{100, 0} {
		limited, result, err := rl.RateLimitCtx(ctx, "key", 100, false)
		require.NoError(t, err)
		require.False(t, limited)
		require.Equal(t, 200, result.Limit)
		require.Equal(t, remaining, result.Remaining)
	}

	// Charging more than the limit should be limited.
	limited, result, err := rl.RateLimitCtx(ctx, "key", 100, false)
	require.NoError(t, err)
	require.True(t, limited)
	require.Equal(t, time.Nanosecond, result.RetryAfter)
	require.Equal(t, 2*time.Nanosecond, result.ResetAfter)

	// Recording an overage still consumes the whole batch and creates debt.
	limited, result, err = rl.RateLimitCtx(ctx, "key", 100, true)
	require.NoError(t, err)
	require.True(t, limited)
	require.Equal(t, 3*time.Nanosecond, result.ResetAfter)
	value, _, err := mst.GetWithTime(ctx, "key")
	require.NoError(t, err)
	require.Equal(t, start.Add(3*time.Nanosecond).UnixNano(), value)

	limited, result, err = rl.RateLimitCtx(ctx, "key", 0, false)
	require.NoError(t, err)
	require.True(t, limited)
	require.Equal(t, time.Nanosecond, result.RetryAfter)

	st.clock = start.Add(time.Nanosecond)
	limited, _, err = rl.RateLimitCtx(ctx, "key", 0, false)
	require.NoError(t, err)
	require.False(t, limited)
	st.clock = start.Add(2 * time.Nanosecond)
	limited, _, err = rl.RateLimitCtx(ctx, "key", 100, false)
	require.NoError(t, err)
	require.False(t, limited)
}

func TestRateLimit_RoundsUpFractionalCharges(t *testing.T) {
	// Each quota unit takes 0.5 ns to refill.
	mst, err := memstore.NewCtx(0)
	require.NoError(t, err)
	start := time.Unix(1000000000, 0)
	st := testStore{store: mst, clock: start}
	rl, err := throttled.NewGCRARateLimiterCtx(&st, throttled.RateQuota{
		MaxRate: throttled.PerDuration(2, time.Nanosecond), MaxBurst: 0,
	})
	require.NoError(t, err)
	ctx := context.Background()

	// Charging one unit of quota means that all quota will be restored
	// in 0.5ns. This sub-nanosecond charge should not disappear,
	// and should be rounded up to 1ns.
	limited, _, err := rl.RateLimitCtx(ctx, "key", 1, false)
	require.NoError(t, err)
	require.False(t, limited)
	value, _, err := mst.GetWithTime(ctx, "key")
	require.NoError(t, err)
	require.Equal(t, start.Add(time.Nanosecond).UnixNano(), value)

	// Because the first charge should've successfully consumed quota,
	// future charges should be limited.
	limited, result, err := rl.RateLimitCtx(ctx, "key", 0, false)
	require.NoError(t, err)
	require.True(t, limited)
	require.Equal(t, time.Nanosecond, result.RetryAfter)

	st.clock = start.Add(time.Nanosecond)
	limited, _, err = rl.RateLimitCtx(ctx, "key", 1, false)
	require.NoError(t, err)
	require.False(t, limited)
}

func TestRateConstructors_PreserveFractionalIntervals(t *testing.T) {
	for _, tc := range []struct {
		name   string
		rate   throttled.Rate
		count  int
		period time.Duration
	}{
		{"nanosecond", throttled.PerDuration(7, 13*time.Nanosecond), 7, 13 * time.Nanosecond},
		{"second", throttled.PerSec(3), 3, time.Second},
		{"minute", throttled.PerMin(7), 7, time.Minute},
		{"hour", throttled.PerHour(11), 11, time.Hour},
		{"day", throttled.PerDay(13), 13, 24 * time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mst, err := memstore.NewCtx(0)
			require.NoError(t, err)
			st := testStore{store: mst, clock: time.Unix(1000000000, 0)}
			rl, err := throttled.NewGCRARateLimiterCtx(&st, throttled.RateQuota{MaxRate: tc.rate, MaxBurst: tc.count - 1})
			require.NoError(t, err)
			limited, result, err := rl.RateLimitCtx(context.Background(), "key", tc.count, false)
			require.NoError(t, err)
			require.False(t, limited)
			assert.InDelta(t, float64(tc.period), float64(result.ResetAfter), 1)
			count, period := tc.rate.Quota()
			assert.Equal(t, tc.count, count)
			assert.Equal(t, tc.period, period)
		})
	}
}

func TestRateLimitRejectsInvalidIntervals(t *testing.T) {
	for _, rate := range []throttled.Rate{
		{},
		throttled.PerSec(0),
		throttled.PerSec(-1),
		throttled.PerDuration(0, 0),
		throttled.PerDuration(1, -time.Second),
		throttled.PerDuration(1, 1<<62),
	} {
		_, err := throttled.NewGCRARateLimiterCtx(nil, throttled.RateQuota{MaxRate: rate, MaxBurst: 1})
		require.Error(t, err)
	}
}
