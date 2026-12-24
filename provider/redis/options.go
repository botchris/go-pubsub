package redis

import "time"

// Option represents an option that can be passed to redis broker.
type Option func(*options)

type options struct {
	address                string
	logger                 Logger
	deliverTimeout         time.Duration
	readGroupTimeout       time.Duration
	readCount              int64
	pendingIdleTime        time.Duration
	pendingClaimInterval   time.Duration
	janitorConsumerTimeout time.Duration
	janitorFrequency       time.Duration
	trimDuration           time.Duration
}

// WithAddress sets the address of the redis server.
func WithAddress(address string) Option {
	return func(o *options) {
		o.address = address
	}
}

// WithLogger defines a logger for the broker. Default: noop logger.
func WithLogger(logger Logger) Option {
	return func(opts *options) {
		opts.logger = logger
	}
}

// WithDeliverTimeout how long to wait trying to send a message to a handler
// until we consider it has timed out. Default: 10s.
func WithDeliverTimeout(to time.Duration) Option {
	return func(opts *options) {
		opts.deliverTimeout = to
	}
}

// WithReadGroupTimeout how long to block on call to redis. Default: 10s.
func WithReadGroupTimeout(readGroupTimeout time.Duration) Option {
	return func(opts *options) {
		opts.readGroupTimeout = readGroupTimeout
	}
}

// WithReadCount sets the maximum number of messages a subscription takes from
// its stream on each read. Default: 0, no limit.
//
// A message read by a consumer is no longer available to the others of its
// group. Without a limit, the first consumer to read takes everything that is
// waiting, holds it in memory, and leaves nothing to the consumers that join
// later. Messages are delivered one by one, so a low count costs one more
// round trip to redis every count messages.
//
// Zero and negative values mean no limit.
func WithReadCount(count int64) Option {
	return func(opts *options) {
		opts.readCount = count
	}
}

// WithPendingIdleTime how long in pending before we claim a message from a
// different consumer. Default: 1 minute.
func WithPendingIdleTime(pendingIdleTime time.Duration) Option {
	return func(opts *options) {
		opts.pendingIdleTime = pendingIdleTime
	}
}

// WithPendingClaimInterval how often a subscription claims the messages that
// other consumers have held for longer than the pending idle time, besides when
// it starts. Default: 0, only when it starts.
//
// Without it, what a consumer that dies had read waits for another one to start
// after the pending idle time, which a quick restart does not do, and is lost if
// the stream is trimmed before. With it, consumers already running take it over.
//
// A consumer stops handling what it read once the pending idle time has passed,
// as others may have claimed it, and leaves the rest for the next claim. Combine
// it with WithReadCount, so that a read is handled well within that time.
//
// Zero and negative values mean only when it starts.
func WithPendingClaimInterval(interval time.Duration) Option {
	return func(opts *options) {
		opts.pendingClaimInterval = interval
	}
}

// WithJanitorConsumerTimeout threshold for an "old" consumer. Default: 1 day.
func WithJanitorConsumerTimeout(janitorConsumerTimeout time.Duration) Option {
	return func(opts *options) {
		opts.janitorConsumerTimeout = janitorConsumerTimeout
	}
}

// WithJanitorFrequency how often do we run the janitor. Default: 4 hour.
func WithJanitorFrequency(janitorFrequency time.Duration) Option {
	return func(opts *options) {
		opts.janitorFrequency = janitorFrequency
	}
}

// WithTrimDuration oldest event in stream, enforced on every publish with an
// approximate XADD MINID, so a stream may briefly hold slightly older entries.
// Default: 5 days.
func WithTrimDuration(trimDuration time.Duration) Option {
	return func(opts *options) {
		opts.trimDuration = trimDuration
	}
}
