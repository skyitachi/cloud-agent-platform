package broker

import (
	"context"
	"time"

	"gateway/contracts"
	"gateway/store"
)

// StoreBroker combines the in-process fast path with periodic PostgreSQL
// polling so SSE subscribers receive events published by other gateway
// replicas (or replayed after a local publish miss).
type StoreBroker struct {
	hub          *Memory
	state        store.Store
	pollInterval time.Duration
}

func NewStore(st store.Store, pollInterval time.Duration) *StoreBroker {
	if pollInterval <= 0 {
		pollInterval = 250 * time.Millisecond
	}
	return &StoreBroker{hub: NewMemory(), state: st, pollInterval: pollInterval}
}

func (b *StoreBroker) Publish(ctx context.Context, sessionID string, ev contracts.Event) error {
	return b.hub.Publish(ctx, sessionID, ev)
}

func (b *StoreBroker) Subscribe(ctx context.Context, sessionID string, fromSeq int64) (<-chan contracts.Event, func(), error) {
	subCtx, cancel := context.WithCancel(ctx)
	localCh, cancelLocal, err := b.hub.Subscribe(subCtx, sessionID, fromSeq)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	out := make(chan contracts.Event, 256)
	go func() {
		defer close(out)
		defer cancelLocal()
		lastSeq := fromSeq
		tenant := ""
		forward := func(ev contracts.Event) bool {
			if ev.Seq <= lastSeq {
				return true
			}
			lastSeq = ev.Seq
			select {
			case out <- ev:
				return true
			case <-subCtx.Done():
				return false
			}
		}
		ticker := time.NewTicker(b.pollInterval)
		defer ticker.Stop()
		poll := func() {
			if tenant == "" {
				if t, err := b.state.LookupSessionTenant(subCtx, sessionID); err == nil {
					tenant = t
				} else {
					return
				}
			}
			events, err := b.state.ListEvents(subCtx, tenant, sessionID, lastSeq, 200)
			if err != nil {
				return
			}
			for _, ev := range events {
				if !forward(ev) {
					return
				}
			}
		}
		poll()
		for {
			select {
			case <-subCtx.Done():
				return
			case ev, ok := <-localCh:
				if !ok {
					localCh = nil
					continue
				}
				if !forward(ev) {
					return
				}
			case <-ticker.C:
				poll()
			}
		}
	}()
	return out, func() {
		cancel()
		cancelLocal()
	}, nil
}
