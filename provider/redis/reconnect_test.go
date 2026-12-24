package redis_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/botchris/go-pubsub"
	redisb "github.com/botchris/go-pubsub/provider/redis"
	"github.com/stretchr/testify/require"
)

const (
	// outage is longer than the retries of the redis client, so that they do
	// not hide it from the subscription.
	outage = 3 * time.Second

	reconnectBlock = 100 * time.Millisecond
	reconnectWait  = 10 * time.Second
)

// publishMore publishes messages straight to the server, numbered from one.
func publishMore(ctx context.Context, t *testing.T, queue *backlog, server string, from, messages int) {
	t.Helper()

	broker, err := redisb.NewBroker(ctx, redisb.WithAddress(server))
	require.NoError(t, err)

	for i := from; i < from+messages; i++ {
		require.NoError(t, broker.Publish(ctx, queue.topic, []byte(strconv.Itoa(i))))
	}
}

func TestReconnect_outage(t *testing.T) {
	t.Parallel()

	const messages = 5

	for name, settle := range map[string]time.Duration{
		"GIVEN a subscription that waits for messages": 300 * time.Millisecond,
		"GIVEN a subscription that is just starting":   0,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()

			queue := newBacklog(ctx, t, 0, "group")
			server := queue.addr
			conn := newLink(t, server, 0)
			queue.addr = conn.addr

			c := &recorder{}
			queue.subscribe(ctx, t, "group", c, redisb.WithReadGroupTimeout(reconnectBlock))
			time.Sleep(settle)

			t.Run("WHEN redis cannot be reached for a while, twice", func(t *testing.T) {
				for round := range 2 {
					conn.cut()
					time.Sleep(outage)
					publishMore(ctx, t, queue, server, round*messages, messages)
					conn.restore(t)

					t.Run("THEN it gets the messages published meanwhile once redis is back", func(t *testing.T) {
						require.Eventually(t, func() bool { return len(merge(c)) == (round+1)*messages }, reconnectWait, 5*time.Millisecond)
						requireEachTimes(t, 1, (round+1)*messages, c)
					})
				}
			})
		})
	}
}

// A redis that restarts without its data, or fails over to a replica that is
// behind, has neither the stream nor its groups.
func TestReconnect_dataLost(t *testing.T) {
	t.Parallel()

	const messages = 5

	t.Run("GIVEN a subscription that has handled some messages", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		queue := newBacklog(ctx, t, messages, "group")

		c := &recorder{}
		queue.subscribe(ctx, t, "group", c, redisb.WithReadGroupTimeout(reconnectBlock))
		require.Eventually(t, func() bool { return c.total() == messages }, 5*time.Second, time.Millisecond)

		t.Run("WHEN redis loses the stream and more are published", func(t *testing.T) {
			require.NoError(t, queue.client.Del(ctx, queue.stream).Err())
			publishMore(ctx, t, queue, queue.addr, messages, messages)

			t.Run("THEN it gets them all", func(t *testing.T) {
				require.Eventually(t, func() bool { return len(merge(c)) == 2*messages }, reconnectWait, 5*time.Millisecond)
				requireEachTimes(t, 1, 2*messages, c)
			})
		})
	})
}

func TestReconnect_stopped(t *testing.T) {
	t.Parallel()

	t.Run("GIVEN a subscription that is retrying to reach redis", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()

		queue := newBacklog(ctx, t, 0, "group")
		server := queue.addr
		conn := newLink(t, server, 0)

		broker, err := redisb.NewBroker(ctx, redisb.WithAddress(conn.addr), redisb.WithReadGroupTimeout(reconnectBlock))
		require.NoError(t, err)

		c := &recorder{}
		sub, err := broker.Subscribe(ctx, queue.topic, pubsub.NewHandler(c.handle), pubsub.WithGroup("group"))
		require.NoError(t, err)

		conn.cut()
		time.Sleep(outage)

		t.Run("WHEN it is stopped and redis comes back THEN it gets no more messages", func(t *testing.T) {
			require.NoError(t, sub.Unsubscribe())
			conn.restore(t)
			publishMore(ctx, t, queue, server, 0, 5)

			time.Sleep(outage)
			require.Zero(t, c.total())
		})
	})
}

// What a consumer had read when redis went away is still its own: it cannot
// confirm it, so it is recovered by a later claim.
func TestReconnect_whileHandling(t *testing.T) {
	t.Parallel()

	const messages = 300

	t.Run("GIVEN a subscription working on a backlog", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()

		queue := newBacklog(ctx, t, messages, "group")
		conn := newLink(t, queue.addr, 0)
		queue.addr = conn.addr

		c := &recorder{delay: 2 * time.Millisecond}
		queue.subscribe(ctx, t, "group", c, claimOptions()...)
		require.Eventually(t, func() bool { return c.total() >= 25 }, 5*time.Second, time.Millisecond)

		t.Run("WHEN redis cannot be reached for a while", func(t *testing.T) {
			conn.cut()
			time.Sleep(outage)
			conn.restore(t)

			t.Run("THEN it handles the whole backlog and leaves nothing pending", func(t *testing.T) {
				require.Eventually(t, func() bool {
					return len(merge(c)) == messages && queue.pending(ctx, t, "group") == 0
				}, reconnectWait, 5*time.Millisecond)

				// At least once: at most the read in progress is repeated.
				require.LessOrEqual(t, c.total()-messages, 10)
			})
		})
	})
}
