// Package broker decouples real-time event delivery from the transport.
// P0 ships an in-process implementation (single replica). P1/P2 can add a
// Redis Streams implementation behind the same interface.
package broker

import (
	"context"
	"sync"

	"gateway/contracts"
)

// Broker publishes canonical events to live subscribers of one session.
type Broker interface {
	Publish(ctx context.Context, sessionID string, ev contracts.Event) error
	// Subscribe returns a channel that first yields buffered events with
	// Seq > fromSeq, then live events. The caller must call cancel when done.
	Subscribe(ctx context.Context, sessionID string, fromSeq int64) (<-chan contracts.Event, func(), error)
}

const (
	defaultHistory  = 4096
	defaultSubQueue = 256
)

type sessionState struct {
	history []contracts.Event
	subs    map[chan contracts.Event]struct{}
}

// Memory is a single-process Broker. Slow subscribers are dropped rather than
// allowed to block the runtime; the SSE handler reconnects and replays from
// PostgreSQL.
type Memory struct {
	mu       sync.Mutex
	sessions map[string]*sessionState
	history  int
}

func NewMemory() *Memory {
	return &Memory{sessions: map[string]*sessionState{}, history: defaultHistory}
}

func (m *Memory) state(sessionID string) *sessionState {
	st, ok := m.sessions[sessionID]
	if !ok {
		st = &sessionState{subs: map[chan contracts.Event]struct{}{}}
		m.sessions[sessionID] = st
	}
	return st
}

func (m *Memory) Publish(_ context.Context, sessionID string, ev contracts.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	st := m.state(sessionID)
	if len(st.history) < m.history {
		st.history = append(st.history, ev)
	} else {
		copy(st.history, st.history[1:])
		st.history[len(st.history)-1] = ev
	}

	for ch := range st.subs {
		select {
		case ch <- ev:
		default:
			// Drop the subscriber; it will reconnect and replay from PG.
			delete(st.subs, ch)
			close(ch)
		}
	}
	return nil
}

func (m *Memory) Subscribe(_ context.Context, sessionID string, fromSeq int64) (<-chan contracts.Event, func(), error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	st := m.state(sessionID)
	var backlog []contracts.Event
	for _, ev := range st.history {
		if ev.Seq > fromSeq {
			backlog = append(backlog, ev)
		}
	}

	ch := make(chan contracts.Event, len(backlog)+defaultSubQueue)
	for _, ev := range backlog {
		ch <- ev
	}
	st.subs[ch] = struct{}{}

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			if _, ok := st.subs[ch]; ok {
				delete(st.subs, ch)
				close(ch)
			}
		})
	}
	return ch, cancel, nil
}
