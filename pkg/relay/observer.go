package relay

import "time"

// Observer receives relay batch publish and stale-claim reaper notifications
// without coupling the relay engine to Prometheus or another metrics library.
type Observer interface {
	OnPublishBatch(duration time.Duration, published int, failed int)
	OnEventPublished(eventType string)
	OnEventFailed(eventType string)
	OnStaleReclaim(count int64)
}

type noopObserver struct{}

func (noopObserver) OnPublishBatch(time.Duration, int, int) {}
func (noopObserver) OnEventPublished(string)                {}
func (noopObserver) OnEventFailed(string)                   {}
func (noopObserver) OnStaleReclaim(int64)                   {}

// WithObserver registers a lifecycle observer for relay metrics and monitoring.
// Passing nil disables observer callbacks (reverts to a no-op observer).
func WithObserver(obs Observer) Option {
	return func(c *Config) {
		c.Observer = obs
	}
}

func (r *Relay) observer() Observer {
	if r.cfg.Observer == nil {
		return noopObserver{}
	}
	return r.cfg.Observer
}
