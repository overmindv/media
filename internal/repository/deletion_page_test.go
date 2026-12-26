package repository

import (
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"strings"
	"testing"
)

func TestDeletionOwnerLocksPreserveKeysAndOrder(t *testing.T) {
	t.Parallel()
	owners := []string{"a0000000-0000-4000-8000-000000000003", "a0000000-0000-4000-8000-000000000001", "a0000000-0000-4000-8000-000000000003"}
	want := make([]int64, 0, len(owners))
	for _, owner := range owners {
		sum := sha256.Sum256([]byte("media/owner/" + owner))
		want = append(want, int64(binary.BigEndian.Uint64(sum[:8]))) //nolint:gosec // проверяем прежнее преобразование ключа блокировки
	}
	slices.Sort(want)
	want = slices.Compact(want)
	sql, args := deletionOwnerLocks(owners).Sql()
	if len(args) != 1 {
		t.Fatal("owner locks are not passed as one array", args)
	}
	keys, ok := args[0].([]int64)
	if !ok || !slices.Equal(keys, want) {
		t.Fatal("lock keys changed, repeated or unsorted", args, want)
	}
	compact := strings.Join(strings.Fields(sql), " ")
	if !strings.Contains(compact, "ORDER BY owner_locks.lock_key ASC") || strings.Contains(compact, "LIMIT") || !strings.Contains(compact, "pg_advisory_xact_lock(owner_locks.lock_key)") {
		t.Fatal("owner lock query lost deterministic order or complete drain", sql)
	}
	for _, owner := range owners {
		if strings.Contains(sql, owner) {
			t.Fatal("owner was interpolated into SQL")
		}
	}
}
