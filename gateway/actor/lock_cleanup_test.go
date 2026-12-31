package actor

import (
	"sync"
	"testing"

	"gateway/broker"
	"gateway/store"
)

func TestActorLockMapCleanup(t *testing.T) {
	m := New(nil, store.NewMemory(), broker.NewMemory(), Config{})

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := "actor_shared"
			if id%2 == 0 {
				unlock := m.lockActor(key)
				unlock()
			} else if unlock, ok := m.tryLockActor(key); ok {
				unlock()
			}
		}(i)
	}
	wg.Wait()

	m.mu.Lock()
	remaining := len(m.locks)
	m.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected actor lock map to be empty after releases, got %d", remaining)
	}
}
