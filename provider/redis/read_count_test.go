package redis_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	redisb "github.com/botchris/go-pubsub/provider/redis"
	"github.com/stretchr/testify/require"
)

func TestReadCount_sameGroup(t *testing.T) {
	const (
		messages = 600
		count    = 10
	)

	t.Run("GIVEN a backlog and no read limit", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		b := newBacklog(ctx, t, messages, "group")

		t.Run("WHEN a second consumer of the group joins the first one", func(t *testing.T) {
			first, second := &recorder{delay: time.Millisecond}, &recorder{delay: time.Millisecond}

			b.subscribe(ctx, t, "group", first)
			require.Eventually(t, func() bool { return first.total() > 0 }, 5*time.Second, time.Millisecond)
			b.subscribe(ctx, t, "group", second)

			t.Run("THEN the first one took the whole backlog and the second one gets nothing", func(t *testing.T) {
				require.Eventually(t, func() bool { return first.total() == messages }, 20*time.Second, 5*time.Millisecond)
				require.Zero(t, second.total())
			})
		})
	})

	for _, joining := range []int{1, 3} {
		t.Run(fmt.Sprintf("GIVEN a backlog and a read limit, WHEN %d consumers join the first one", joining), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			b := newBacklog(ctx, t, messages, "group")

			consumers := []*recorder{{delay: time.Millisecond}}
			b.subscribe(ctx, t, "group", consumers[0], redisb.WithReadCount(count))
			require.Eventually(t, func() bool { return consumers[0].total() > 0 }, 5*time.Second, time.Millisecond)

			for i := 0; i < joining; i++ {
				c := &recorder{delay: time.Millisecond}
				consumers = append(consumers, c)

				b.subscribe(ctx, t, "group", c, redisb.WithReadCount(count))
			}

			held := int64(0)

			require.Eventually(t, func() bool {
				held = max(held, b.mostHeld(ctx, t, "group"))

				return sum(consumers) >= messages
			}, 20*time.Second, time.Millisecond)

			t.Run("THEN every message is delivered exactly once in the group", func(t *testing.T) {
				requireEachTimes(t, 1, messages, consumers...)
			})

			t.Run("AND every consumer does its share", func(t *testing.T) {
				fair := messages / len(consumers)

				for i, c := range consumers {
					t.Logf("consumer %d: %d of %d", i, c.total(), messages)
					require.GreaterOrEqual(t, c.total(), fair/2, "consumer %d", i)
				}
			})

			t.Run("AND no consumer ever holds more messages than the limit", func(t *testing.T) {
				require.Positive(t, held)
				require.LessOrEqual(t, held, int64(count))
			})
		})
	}
}

func TestReadCount_differentGroups(t *testing.T) {
	const messages = 200

	t.Run("GIVEN a backlog and two groups with two consumers each", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		b := newBacklog(ctx, t, messages, "group-a", "group-b")

		groups := map[string][]*recorder{
			"group-a": {{delay: time.Millisecond}, {delay: time.Millisecond}},
			"group-b": {{delay: time.Millisecond}, {delay: time.Millisecond}},
		}

		for group, consumers := range groups {
			for _, c := range consumers {
				b.subscribe(ctx, t, group, c, redisb.WithReadCount(10))
			}
		}

		for group, consumers := range groups {
			t.Run("THEN "+group+" gets its own copy of every message, once", func(t *testing.T) {
				require.Eventually(t, func() bool { return sum(consumers) >= messages }, 20*time.Second, 5*time.Millisecond)
				requireEachTimes(t, 1, messages, consumers...)
			})
		}
	})
}

func TestReadCount_consumerLost(t *testing.T) {
	const (
		messages = 200
		count    = 10
	)

	t.Run("GIVEN a consumer that goes away while it works on a backlog", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		b := newBacklog(ctx, t, messages, "group")

		lostCtx, lose := context.WithCancel(ctx)
		defer lose()

		lost := &recorder{delay: time.Millisecond, until: lostCtx}
		b.subscribe(lostCtx, t, "group", lost, redisb.WithReadCount(count))
		require.Eventually(t, func() bool { return lost.total() >= count+count/2 }, 5*time.Second, time.Millisecond)
		lose()

		// Long enough for it to stop, and for its messages to be claimed.
		idle := 300 * time.Millisecond
		time.Sleep(idle)

		pending := b.pending(ctx, t, "group")
		require.Positive(t, pending)

		t.Run("THEN it leaves at most one read without acknowledging", func(t *testing.T) {
			require.LessOrEqual(t, pending, int64(count))
		})

		t.Run("AND a consumer that starts later delivers them with the rest of the backlog", func(t *testing.T) {
			next := &recorder{}
			b.subscribe(ctx, t, "group", next, redisb.WithReadCount(count), redisb.WithPendingIdleTime(idle/2))

			require.Eventually(t, func() bool { return len(merge(lost, next)) == messages }, 20*time.Second, 5*time.Millisecond)
			require.Eventually(t, func() bool {
				return b.pending(ctx, t, "group") == 0
			}, 5*time.Second, 5*time.Millisecond)

			// At least once: what was delivered but not acknowledged repeats.
			require.LessOrEqual(t, lost.total()+next.total()-messages, count)
		})
	})
}

func TestReadCount_noLimitValues(t *testing.T) {
	for _, count := range []int64{0, -1} {
		t.Run(fmt.Sprintf("GIVEN a read count of %d WHEN consuming a backlog THEN it is read at once", count), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			b := newBacklog(ctx, t, 150, "group")

			c := &recorder{delay: time.Millisecond}
			b.subscribe(ctx, t, "group", c, redisb.WithReadCount(count))

			require.Eventually(t, func() bool { return c.total() > 0 }, 5*time.Second, time.Millisecond)
			require.Greater(t, b.mostHeld(ctx, t, "group"), int64(50))
		})
	}
}

// A consumer that starts claims the messages others have held for longer than
// the pending idle time, taking them for lost. One that reads more than it can
// handle in that time gets them handled twice whenever another one joins.
func TestReadCount_joiningConsumer(t *testing.T) {
	const (
		messages = 200
		delay    = 5 * time.Millisecond
		idle     = 300 * time.Millisecond
	)

	for name, tc := range map[string]struct {
		count int64
		twice bool
	}{
		"GIVEN a consumer with no limit, holding messages for longer than the idle time": {count: 0, twice: true},
		"GIVEN a consumer that handles what it reads well within the idle time":          {count: 10},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			queue := newBacklog(ctx, t, messages, "group")
			first, second := &recorder{delay: delay}, &recorder{delay: delay}
			options := []redisb.Option{redisb.WithReadCount(tc.count), redisb.WithPendingIdleTime(idle)}

			queue.subscribe(ctx, t, "group", first, options...)

			t.Run("WHEN another one joins after that time", func(t *testing.T) {
				time.Sleep(idle + 100*time.Millisecond)
				queue.subscribe(ctx, t, "group", second, options...)

				require.Eventually(t, func() bool {
					return len(merge(first, second)) == messages && queue.pending(ctx, t, "group") == 0
				}, 10*time.Second, 5*time.Millisecond)

				time.Sleep(idle)

				handled := first.total() + second.total()
				t.Logf("%d messages handled %d times", messages, handled)

				if tc.twice {
					t.Run("THEN messages the first still holds are handled twice", func(t *testing.T) {
						require.Greater(t, handled, messages)
					})

					return
				}

				t.Run("THEN each message is handled once", func(t *testing.T) {
					requireEachTimes(t, 1, messages, first, second)
				})
			})
		})
	}
}

// BenchmarkReadCount drains a backlog with one consumer, helped by three more
// that join shortly after, for several read counts. Redis is a millisecond
// away and each message takes a few more, as one call to another service.
//
//	go test -run=^$ -bench=ReadCount -benchtime=1x ./provider/redis
//
// It reports how long the backlog takes, the share of the busiest consumer
// (25 % is a perfect split) and the most messages a consumer held.
func BenchmarkReadCount(b *testing.B) {
	const (
		messages = 2200
		latency  = time.Millisecond
		delay    = 5 * time.Millisecond
	)

	for _, count := range []int64{1, 10, 50, 100, 250, 500, 1000, 0} {
		b.Run(fmt.Sprintf("count=%d", count), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)

				queue := newBacklog(ctx, b, messages, "group")
				queue.addr = newLink(b, queue.addr, latency).addr
				consumers := []*recorder{{delay: delay}, {delay: delay}, {delay: delay}, {delay: delay}}
				start := time.Now()

				queue.subscribe(ctx, b, "group", consumers[0], redisb.WithReadCount(count))
				time.Sleep(100 * time.Millisecond)

				for _, c := range consumers[1:] {
					queue.subscribe(ctx, b, "group", c, redisb.WithReadCount(count))
				}

				held := int64(0)

				for sum(consumers) < messages && ctx.Err() == nil {
					held = max(held, queue.mostHeld(ctx, b, "group"))

					time.Sleep(5 * time.Millisecond)
				}

				require.NoError(b, ctx.Err())

				busiest := 0
				for _, c := range consumers {
					busiest = max(busiest, c.total())
				}

				b.ReportMetric(time.Since(start).Seconds(), "s/backlog")
				b.ReportMetric(100*float64(busiest)/messages, "%busiest")
				b.ReportMetric(float64(held), "held")
				b.ReportMetric(0, "ns/op")

				cancel()
			}
		})
	}
}
