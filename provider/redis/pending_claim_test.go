package redis_test

import (
	"context"
	"testing"
	"time"

	redisb "github.com/botchris/go-pubsub/provider/redis"
	"github.com/stretchr/testify/require"
)

const (
	// claimIdle is how long a message is held before others may claim it.
	claimIdle = 300 * time.Millisecond

	// claimEvery is how often running consumers claim. They only do between
	// reads, so these must not block for long.
	claimEvery = 100 * time.Millisecond
	claimBlock = 50 * time.Millisecond
)

func claimOptions(option ...redisb.Option) []redisb.Option {
	return append([]redisb.Option{
		redisb.WithReadCount(10),
		redisb.WithPendingIdleTime(claimIdle),
		redisb.WithReadGroupTimeout(claimBlock),
		redisb.WithPendingClaimInterval(claimEvery),
	}, option...)
}

// loseConsumer starts a consumer that goes away with messages in its hands, as
// a process that dies, and returns what it handled.
func loseConsumer(ctx context.Context, t *testing.T, queue *backlog, option ...redisb.Option) *recorder {
	t.Helper()

	lostCtx, lose := context.WithCancel(ctx)
	defer lose()

	lost := &recorder{delay: 5 * time.Millisecond, until: lostCtx}
	queue.subscribe(lostCtx, t, "group", lost, option...)

	require.Eventually(t, func() bool { return lost.total() >= 3 }, 5*time.Second, time.Millisecond)
	lose()

	return lost
}

func TestPendingClaim_consumerLost(t *testing.T) {
	const messages = 200

	for name, tc := range map[string]struct {
		runningBefore bool
		option        []redisb.Option
		recovered     bool
	}{
		"GIVEN other consumers already running":                            {runningBefore: true, recovered: true},
		"GIVEN a consumer that restarts at once":                           {recovered: true},
		"GIVEN a consumer that restarts at once, and claims only on start": {option: []redisb.Option{redisb.WithPendingClaimInterval(0)}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			queue := newBacklog(ctx, t, messages, "group")
			options := claimOptions(tc.option...)
			others := []*recorder{{delay: time.Millisecond}, {delay: time.Millisecond}, {delay: time.Millisecond}}

			if tc.runningBefore {
				for _, c := range others {
					queue.subscribe(ctx, t, "group", c, options...)
				}
			}

			t.Run("WHEN one goes away with messages it did not handle", func(t *testing.T) {
				lost := loseConsumer(ctx, t, queue, options...)

				if !tc.runningBefore {
					queue.subscribe(ctx, t, "group", others[0], options...)
				}

				all := append(others, lost)

				if !tc.recovered {
					t.Run("THEN they are never handled, though it is back", func(t *testing.T) {
						time.Sleep(5 * claimIdle)

						require.Positive(t, queue.pending(ctx, t, "group"))
						require.Less(t, len(merge(all...)), messages)
					})

					return
				}

				t.Run("THEN the others handle them", func(t *testing.T) {
					require.Eventually(t, func() bool {
						return len(merge(all...)) == messages && queue.pending(ctx, t, "group") == 0
					}, 10*time.Second, 5*time.Millisecond)

					t.Run("AND only one of them handles each", func(t *testing.T) {
						time.Sleep(2 * claimIdle)

						for m, times := range merge(others...) {
							require.Equal(t, 1, times, "message %s", m)
						}
					})
				})
			})
		})
	}
}

// Consumers that claim all the time must not repeat what a slow one is still
// working on: it lets go of what it could not handle in time.
func TestPendingClaim_slowConsumer(t *testing.T) {
	const (
		messages = 300
		delay    = 10 * time.Millisecond
	)

	for name, count := range map[string]int64{
		"GIVEN consumers that handle a read well within the idle time": 10,
		"GIVEN consumers that read more than they can handle in it":    0,
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			queue := newBacklog(ctx, t, messages, "group")
			consumers := []*recorder{{delay: delay}, {delay: delay}, {delay: delay}}

			for _, c := range consumers {
				queue.subscribe(ctx, t, "group", c, claimOptions(redisb.WithReadCount(count))...)
			}

			t.Run("WHEN they drain a backlog", func(t *testing.T) {
				require.Eventually(t, func() bool {
					return len(merge(consumers...)) == messages && queue.pending(ctx, t, "group") == 0
				}, 15*time.Second, 5*time.Millisecond)

				repeated := sum(consumers) - messages
				t.Logf("%d of %d messages repeated", repeated, messages)

				if count > 0 {
					t.Run("THEN no message is repeated", func(t *testing.T) {
						require.Zero(t, repeated)
					})

					return
				}

				t.Run("THEN at most the one in progress when the time is up is repeated", func(t *testing.T) {
					// 10 idle times at most to drain it, by three consumers.
					require.LessOrEqual(t, repeated, 30)
				})
			})
		})
	}
}

// A message that keeps failing is still dropped after its attempts, claims or
// not, and does not hold the ones behind it.
func TestPendingClaim_failingHandler(t *testing.T) {
	const messages = 20

	t.Run("GIVEN a handler that always fails", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		queue := newBacklog(ctx, t, messages, "group")
		done, stop := context.WithCancel(ctx)
		stop()

		queue.subscribe(ctx, t, "group", &recorder{until: done}, claimOptions()...)

		t.Run("WHEN it drains a backlog THEN each message is tried three times and nothing is left pending", func(t *testing.T) {
			require.Eventually(t, func() bool {
				return queue.client.XLen(ctx, queue.stream).Val() == 3*messages && queue.pending(ctx, t, "group") == 0
			}, 10*time.Second, 5*time.Millisecond)

			time.Sleep(2 * claimIdle)
			require.EqualValues(t, 3*messages, queue.client.XLen(ctx, queue.stream).Val())
		})
	})
}
