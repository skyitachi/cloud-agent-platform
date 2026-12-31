package store

import "testing"

func TestListMigrationsOrdered(t *testing.T) {
	ms, err := ListMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if len(ms) < 10 {
		t.Fatalf("migrations = %d, want >= 10", len(ms))
	}
	seen := map[string]bool{}
	last := ""
	for _, m := range ms {
		if seen[m.Version] {
			t.Fatalf("duplicate migration %s", m.Version)
		}
		seen[m.Version] = true
		if m.Version < last {
			t.Fatalf("migrations out of order: %s < %s", m.Version, last)
		}
		last = m.Version
	}
	for _, v := range append(baselineVersions, "0010_queue_indexes.sql", "0011_actors.sql", "0012_substrate_runtime.sql", "0013_multi_actor.sql", "0014_outbox.sql", "0015_approvals.sql") {
		if !seen[v] {
			t.Fatalf("missing migration %s", v)
		}
	}
}
