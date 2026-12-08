package consumer

import "time"

// Observer receives lifecycle callbacks from the Idempotent Consumer without
// coupling pkg/consumer to any concrete metrics backend.
type Observer interface {
	OnProcessed(eventType string, e2eLatency time.Duration)
	OnDedupHit(eventType string)
	OnError(eventType string)
}

type noopObserver struct{}

func (noopObserver) OnProcessed(string, time.Duration) {}
func (noopObserver) OnDedupHit(string)                 {}
func (noopObserver) OnError(string)                    {}

// WithObserver registers an observability callback receiver. Passing nil keeps
// the default no-op observer.
func WithObserver(obs Observer) Option {
	return func(c *Config) {
		if obs != nil {
			c.Observer = obs
		}
	}
}

func (c *idempotentConsumer) observer() Observer {
	if c.cfg.Observer == nil {
		return noopObserver{}
	}
	return c.cfg.Observer
}
