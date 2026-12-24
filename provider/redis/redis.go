package redis

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/botchris/go-pubsub"
	"github.com/kubemq-io/kubemq-go/pkg/uuid"
	"github.com/redis/go-redis/v9"
)

type broker struct {
	ctx         context.Context
	cancel      context.CancelFunc
	options     *options
	redisClient *redis.Client
	attempts    map[string]int
	subs        map[pubsub.Topic]map[string]pubsub.StoppableSubscription
	mu          sync.RWMutex
}

// NewBroker builds a new broker that uses redis streams as exchange mechanism.
//
// This implementation is based on go-micro implementation:
// https://github.com/asim/go-micro
func NewBroker(ctx context.Context, option ...Option) (pubsub.Broker, error) {
	opts := &options{
		logger:                 noopLogger{},
		deliverTimeout:         10 * time.Second,
		readGroupTimeout:       10 * time.Second,
		pendingIdleTime:        60 * time.Second,
		janitorConsumerTimeout: 24 * time.Hour,
		janitorFrequency:       4 * time.Hour,
		trimDuration:           5 * 24 * time.Hour,
	}

	for _, o := range option {
		o(opts)
	}

	client := redis.NewClient(&redis.Options{Addr: opts.address})
	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("%w: redis connection error", err)
	}

	ctx, cancel := context.WithCancel(ctx)

	b := &broker{
		ctx:         ctx,
		cancel:      cancel,
		options:     opts,
		redisClient: client,
		attempts:    make(map[string]int),
		subs:        make(map[pubsub.Topic]map[string]pubsub.StoppableSubscription),
	}

	b.runJanitor()

	return b, nil
}

func (r *broker) Publish(ctx context.Context, topic pubsub.Topic, msg interface{}) error {
	body, isBinary := msg.([]byte)
	if !isBinary {
		return fmt.Errorf("expecting message to be of type []byte, but got `%T`", msg)
	}

	return r.redisClient.XAdd(ctx, &redis.XAddArgs{
		Stream: streamName(topic),
		MinID:  r.trimMinID(),
		Approx: true,
		Values: map[string]interface{}{"event": string(body), "attempt": 1},
	}).Err()
}

func (r *broker) Subscribe(_ context.Context, topic pubsub.Topic, handler pubsub.Handler, option ...pubsub.SubscribeOption) (pubsub.Subscription, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.subs[topic]; !ok {
		r.subs[topic] = make(map[string]pubsub.StoppableSubscription)
	}

	opts := pubsub.NewSubscribeOptions(option...)
	if opts.Group == "" {
		opts.Group = uuid.New()
	}

	sid := uuid.New()
	unsub := func() error {
		r.mu.Lock()
		defer r.mu.Unlock()

		subs, ok := r.subs[topic]
		if !ok {
			return nil
		}

		sub, ok := subs[sid]
		if !ok {
			return nil
		}

		sub.Stop()
		delete(r.subs[topic], sid)

		return nil
	}

	sub, err := pubsub.NewStoppableSubscription(r.ctx, sid, topic, handler, unsub, opts)
	if err != nil {
		return nil, err
	}

	r.subs[topic][sid] = sub

	if err := r.consume(topic, r.subs[topic][sid]); err != nil {
		return nil, err
	}

	return sub, nil
}

func (r *broker) Shutdown(_ context.Context) error {
	r.cancel()

	return nil
}

func (r *broker) consume(t pubsub.Topic, sub pubsub.StoppableSubscription) error {
	topic := streamName(t)
	groupID := sub.Options().Group

	// where the group starts again if redis loses it: IDs are timestamps, so
	// nothing published from now on is skipped
	position := strconv.FormatInt(time.Now().UnixMilli(), 10)

	if err := r.createGroup(sub.Context(), topic, groupID, "$"); err != nil {
		return err
	}

	consumerName := uuid.New()

	go func() {
		defer func() {
			r.options.logger.Infof("Deleting consumer %s %s %s", topic, groupID, consumerName)

			// try to clean up the consumer
			err := callWithRetry(func() error {
				return r.redisClient.XGroupDelConsumer(sub.Context(), topic, groupID, consumerName).Err()
			}, 2)

			if err != nil {
				r.options.logger.Errorf("Error deleting consumer %s", err)
			}
		}()

		done := sub.Context().Done()

		claimed := false
		lastClaim := time.Time{}

		for {
			select {
			case <-done:
				return
			default:
			}

			every := r.options.pendingClaimInterval

			// sweep up any old pending messages, when starting and then
			// periodically if asked to
			if !claimed || (every > 0 && time.Since(lastClaim) >= every) {
				if err := r.claimPending(sub, t, consumerName); err != nil {
					r.options.logger.Errorf("Error claiming pending messages from stream %s: %s", topic, err)
					r.awaitRedis(sub.Context(), topic, groupID, position)
				} else {
					claimed = true
					lastClaim = time.Now()
				}
			}

			res := r.redisClient.XReadGroup(sub.Context(), &redis.XReadGroupArgs{
				Group:    groupID,
				Consumer: consumerName,
				Streams:  []string{topic, ">"},
				Count:    r.options.readCount,
				Block:    r.options.readGroupTimeout,
			})

			sl, err := res.Result()

			if err != nil && !errors.Is(err, redis.Nil) {
				if sub.Context().Err() != nil {
					return
				}

				// redis may be back at any time: a subscription only ends when
				// it is stopped
				r.options.logger.Errorf("Error reading from stream %s: %s", topic, err)
				r.awaitRedis(sub.Context(), topic, groupID, position)

				continue
			}

			if len(sl) == 0 || len(sl[0].Messages) == 0 {
				continue
			}

			msgs := sl[0].Messages
			position = msgs[len(msgs)-1].ID

			if err := r.processMessages(msgs, sub, t, 2); err != nil {
				r.options.logger.Errorf("Error processing message %s", err)
				//return
				continue
			}
		}
	}()

	return nil
}

// createGroup creates a consumer group that reads what comes after the given
// position, and its stream, unless they exist.
func (r *broker) createGroup(ctx context.Context, topic, groupID, position string) error {
	err := callWithRetry(func() error {
		return r.redisClient.XGroupCreateMkStream(ctx, topic, groupID, position).Err()
	}, 2)

	if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP") {
		return err
	}

	return nil
}

// awaitRedis waits a little after an error and makes sure that the group exists,
// as redis may come back without its data.
func (r *broker) awaitRedis(ctx context.Context, topic, groupID, position string) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(jitter(2 * time.Second)):
	}

	if err := r.createGroup(ctx, topic, groupID, position); err != nil && ctx.Err() == nil {
		r.options.logger.Errorf("Error creating group %s of stream %s: %s", groupID, topic, err)
	}
}

// claimPending takes over and handles the messages of the group that any
// consumer has held for longer than the pending idle time.
func (r *broker) claimPending(sub pubsub.StoppableSubscription, t pubsub.Topic, consumerName string) error {
	const pageSize = 50

	topic := streamName(t)
	groupID := sub.Options().Group
	start := "-"

	for sub.Context().Err() == nil {
		var pendingCmd *redis.XPendingExtCmd

		err := callWithRetry(func() error {
			pendingCmd = r.redisClient.XPendingExt(sub.Context(), &redis.XPendingExtArgs{
				Stream: topic,
				Group:  groupID,
				Start:  start,
				End:    "+",
				Count:  pageSize,
			})

			return pendingCmd.Err()
		}, 2)

		if err != nil && !errors.Is(err, redis.Nil) {
			return fmt.Errorf("error finding pending messages: %w", err)
		}

		pend := pendingCmd.Val()
		if len(pend) == 0 {
			return nil
		}

		pendingIDs := make([]string, len(pend))
		for i, p := range pend {
			pendingIDs[i] = p.ID
		}

		var claimCmd *redis.XMessageSliceCmd

		err = callWithRetry(func() error {
			claimCmd = r.redisClient.XClaim(sub.Context(), &redis.XClaimArgs{
				Stream:   topic,
				Group:    groupID,
				Consumer: consumerName,
				MinIdle:  r.options.pendingIdleTime,
				Messages: pendingIDs,
			})

			return claimCmd.Err()
		}, 2)

		if err != nil {
			return fmt.Errorf("error claiming messages: %w", err)
		}

		if err := r.processMessages(claimCmd.Val(), sub, t, 2); err != nil {
			return fmt.Errorf("error reprocessing messages: %w", err)
		}

		if len(pendingIDs) < pageSize {
			return nil
		}

		start = incrementID(pendingIDs[pageSize-1])
	}

	return nil
}

func (r *broker) processMessages(msgs []redis.XMessage, sub pubsub.StoppableSubscription, t pubsub.Topic, retryLimit int) error {
	topic := streamName(t)
	groupID := sub.Options().Group
	taken := time.Now()

	for i, v := range msgs {
		// other consumers may have claimed the rest by now: leave them pending
		// for the next claim of any of them, this one included
		if i > 0 && r.options.pendingClaimInterval > 0 && time.Since(taken) >= r.options.pendingIdleTime {
			return nil
		}

		vid := v.ID
		evBytes := v.Values["event"]

		bStr, ok := evBytes.(string)
		if !ok {
			r.options.logger.Warnf("Failed to convert to bytes, discarding %s", vid)
			r.redisClient.XAck(sub.Context(), topic, groupID, vid)
			continue
		}

		ev := []byte(bStr)

		attemptsKey := fmt.Sprintf("%s:%s:%s", topic, groupID, vid)
		r.mu.Lock()
		r.attempts[attemptsKey], _ = strconv.Atoi(v.Values["attempt"].(string))
		r.mu.Unlock()

		dCtx, cancel := context.WithTimeout(sub.Context(), r.options.deliverTimeout)
		dErr := sub.Handler().Deliver(dCtx, t, ev)
		cancel()

		ack := func() error {
			r.mu.Lock()
			delete(r.attempts, attemptsKey)
			r.mu.Unlock()

			return r.redisClient.XAck(sub.Context(), topic, groupID, vid).Err()
		}

		nack := func() error {
			// no way to nack a message. Best you can do is to ack and readd
			if err := r.redisClient.XAck(sub.Context(), topic, groupID, vid).Err(); err != nil {
				return err
			}

			r.mu.RLock()
			attempt := r.attempts[attemptsKey]
			r.mu.RUnlock()

			if retryLimit > 0 && attempt > retryLimit {
				// don't read
				r.mu.Lock()
				delete(r.attempts, attemptsKey)
				r.mu.Unlock()

				return nil
			}

			return r.redisClient.XAdd(sub.Context(),
				&redis.XAddArgs{
					Stream: topic,
					MinID:  r.trimMinID(),
					Approx: true,
					Values: map[string]interface{}{
						"event":   string(ev),
						"attempt": attempt + 1,
					},
				},
			).Err()
		}

		if sub.Options().AutoAck {
			if dErr == nil {
				if err := ack(); err != nil {
					r.options.logger.Warnf("ack failed")
				}

				continue
			}

			if err := nack(); err != nil {
				r.options.logger.Warnf("nack failed")
			}
		}
	}

	return nil
}

// trimMinID is the oldest entry ID a stream keeps: every XADD carries it as
// MINID, so Redis enforces the retention on each write and no stream grows
// past it, whatever the janitor manages to do.
func (r *broker) trimMinID() string {
	return strconv.FormatInt(time.Now().Add(-r.options.trimDuration).UnixMilli(), 10)
}
