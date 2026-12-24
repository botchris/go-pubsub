package redis_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/botchris/go-pubsub"
	redisb "github.com/botchris/go-pubsub/provider/redis"
	"github.com/kubemq-io/kubemq-go/pkg/uuid"
	"github.com/redis/go-redis/v9"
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

// backlog is a topic of its own for each test in a real redis, at REDIS_ADDR
// or localhost:6379. The in-memory one is no use here: its XCLAIM ignores the
// minimum idle time, so a consumer that joins steals what others work on.
type backlog struct {
	addr   string
	topic  pubsub.Topic
	stream string
	client *redis.Client
}

// newBacklog leaves messages waiting for the given groups, which have no
// consumers yet.
func newBacklog(ctx context.Context, t testing.TB, messages int, groups ...string) *backlog {
	t.Helper()

	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}

	topic := "read-count-" + uuid.New()
	b := &backlog{
		addr:   addr,
		topic:  pubsub.Topic(topic),
		stream: "stream-" + topic,
		client: redis.NewClient(&redis.Options{Addr: addr}),
	}

	t.Cleanup(func() {
		_ = b.client.Del(context.Background(), b.stream).Err()
		_ = b.client.Close()
	})

	for _, group := range groups {
		require.NoError(t, b.client.XGroupCreateMkStream(ctx, b.stream, group, "$").Err())
	}

	broker, err := redisb.NewBroker(ctx, redisb.WithAddress(addr))
	require.NoError(t, err)

	for i := 0; i < messages; i++ {
		require.NoError(t, broker.Publish(ctx, b.topic, []byte(strconv.Itoa(i))))
	}

	return b
}

// subscribe joins a group from a broker of its own, as another process would.
func (b *backlog) subscribe(ctx context.Context, t testing.TB, group string, c *recorder, option ...redisb.Option) {
	t.Helper()

	broker, err := redisb.NewBroker(ctx, append(option, redisb.WithAddress(b.addr))...)
	require.NoError(t, err)

	_, err = broker.Subscribe(ctx, b.topic, pubsub.NewHandler(c.handle), pubsub.WithGroup(group))
	require.NoError(t, err)
}

// pending is how many messages a group has read and not acknowledged yet.
func (b *backlog) pending(ctx context.Context, t testing.TB, group string) int64 {
	t.Helper()

	pending, err := b.client.XPending(ctx, b.stream, group).Result()
	require.NoError(t, err)

	return pending.Count
}

// mostHeld is how many messages the busiest consumer of a group has read and
// not acknowledged yet.
func (b *backlog) mostHeld(ctx context.Context, t testing.TB, group string) int64 {
	t.Helper()

	consumers, err := b.client.XInfoConsumers(ctx, b.stream, group).Result()
	require.NoError(t, err)

	most := int64(0)
	for _, c := range consumers {
		most = max(most, c.Pending)
	}

	return most
}

// recorder handles messages, taking some time for each, and counts them.
type recorder struct {
	delay time.Duration
	until context.Context // nolint: containedctx

	mu   sync.Mutex
	seen map[string]int
}

func (r *recorder) handle(_ context.Context, _ pubsub.Topic, m []byte) error {
	if r.until != nil && r.until.Err() != nil {
		return r.until.Err()
	}

	time.Sleep(r.delay)

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.seen == nil {
		r.seen = make(map[string]int)
	}

	r.seen[string(m)]++

	return nil
}

func (r *recorder) total() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	n := 0
	for _, times := range r.seen {
		n += times
	}

	return n
}

func sum(consumers []*recorder) int {
	n := 0
	for _, c := range consumers {
		n += c.total()
	}

	return n
}

func merge(consumers ...*recorder) map[string]int {
	all := make(map[string]int)

	for _, c := range consumers {
		c.mu.Lock()

		for m, times := range c.seen {
			all[m] += times
		}

		c.mu.Unlock()
	}

	return all
}

func requireEachTimes(t testing.TB, times, messages int, consumers ...*recorder) {
	t.Helper()

	all := merge(consumers...)
	require.Len(t, all, messages)

	for m, n := range all {
		require.Equal(t, times, n, "message %s", m)
	}
}

// remote is an address that forwards to the given one, taking the given time
// longer to deliver each request, as a server in another host would.
func remote(b *testing.B, addr string, latency time.Duration) string {
	b.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(b, err)

	b.Cleanup(func() { _ = listener.Close() })

	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}

			go forward(client, addr, latency)
		}
	}()

	return listener.Addr().String()
}

func forward(client net.Conn, addr string, latency time.Duration) {
	defer func() { _ = client.Close() }()

	server, err := net.Dial("tcp", addr)
	if err != nil {
		return
	}

	defer func() { _ = server.Close() }()

	go func() {
		_, _ = io.Copy(client, server)
		_ = client.Close()
	}()

	buf := make([]byte, 64*1024)

	for {
		n, err := client.Read(buf)
		if err != nil {
			return
		}

		time.Sleep(latency)

		if _, err := server.Write(buf[:n]); err != nil {
			return
		}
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
				queue.addr = remote(b, queue.addr, latency)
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
