package redis_test

import (
	"context"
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

// link is an address that forwards to a server until it is cut, taking the
// given time longer to deliver each request, as a server in another host would.
type link struct {
	addr    string
	server  string
	latency time.Duration

	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]struct{}
}

func newLink(t testing.TB, server string, latency time.Duration) *link {
	t.Helper()

	l := &link{addr: "127.0.0.1:0", server: server, latency: latency, conns: make(map[net.Conn]struct{})}
	l.restore(t)
	t.Cleanup(l.cut)

	return l
}

// cut closes the connections and refuses new ones, until it is restored.
func (l *link) cut() {
	l.mu.Lock()
	defer l.mu.Unlock()

	_ = l.listener.Close()

	for c := range l.conns {
		_ = c.Close()
	}
}

func (l *link) restore(t testing.TB) {
	t.Helper()

	listener, err := net.Listen("tcp", l.addr)
	require.NoError(t, err)

	l.mu.Lock()
	defer l.mu.Unlock()

	l.addr = listener.Addr().String()
	l.listener = listener

	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}

			go l.forward(client)
		}
	}()
}

func (l *link) forward(client net.Conn) {
	defer l.track(client)()

	server, err := net.Dial("tcp", l.server)
	if err != nil {
		return
	}

	defer l.track(server)()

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

		time.Sleep(l.latency)

		if _, err := server.Write(buf[:n]); err != nil {
			return
		}
	}
}

// track keeps a connection to close it on a cut, and returns how to end it.
func (l *link) track(c net.Conn) func() {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.conns[c] = struct{}{}

	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()

		delete(l.conns, c)

		_ = c.Close()
	}
}
