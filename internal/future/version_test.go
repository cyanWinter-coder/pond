package future

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alitto/pond/v2/internal/assert"
)

// TestCompositeFutureDuplicateResolutionsConcurrentlyCommitOnce verifies that
// concurrent retries of the same logical branch (same index) produce a single
// final outcome.
func TestCompositeFutureDuplicateResolutionsConcurrentlyCommitOnce(t *testing.T) {
	future, resolve := NewCompositeFuture[int](context.Background())

	const retries = 32
	var wg sync.WaitGroup
	wg.Add(retries)

	for i := 0; i < retries; i++ {
		i := i
		go func() {
			defer wg.Done()
			resolve(0, i, nil)
		}()
	}
	wg.Wait()

	values, _, err, _ := future.Snapshot(1)

	assert.Equal(t, nil, err)
	assert.Equal(t, 1, len(values))

	// The committed outcome must be one of the retried values, never a merge
	// or an out-of-range default.
	assert.True(t, values[0] >= 0 && values[0] < retries)

	// Exactly one branch is committed: a retry can never inflate the count and
	// satisfy a wait for a second branch.
	_, _, _, snapshotVersion := future.Snapshot(2)
	assert.Equal(t, uint64(1), snapshotVersion)
}

// TestCompositeFutureVersionAdvancesAndStaleWritesAreRejected verifies the
// monotonically increasing aggregation version is attached to each committed
// entry and that older state can never overwrite newer state.
func TestCompositeFutureVersionAdvancesAndStaleWritesAreRejected(t *testing.T) {
	future, resolve := NewCompositeFuture[int](context.Background())

	assert.Equal(t, uint64(0), future.Version())

	resolve(0, 10, nil)
	v1 := future.Version()
	assert.True(t, v1 > 0)

	values, versions, err, snapshotVersion := future.Snapshot(2)

	assert.Equal(t, nil, err)
	assert.Equal(t, v1, snapshotVersion)
	assert.Equal(t, 10, values[0])
	assert.Equal(t, v1, versions[0])
	assert.Equal(t, uint64(0), versions[1]) // Not committed.

	// A duplicate (stale) resolution for index 0 must be discarded: neither the
	// value nor the version can move backwards or be rewritten.
	resolve(0, 99, nil)

	values, versions, _, snapshotVersion = future.Snapshot(2)

	assert.Equal(t, v1, snapshotVersion)
	assert.Equal(t, 10, values[0])
	assert.Equal(t, v1, versions[0])

	// Committing a new branch advances the version further.
	resolve(1, 20, nil)
	v2 := future.Version()
	assert.True(t, v2 > v1)

	_, versions, _, _ = future.Snapshot(2)
	assert.Equal(t, v1, versions[0])
	assert.Equal(t, v2, versions[1])
}

// TestCompositeFutureLateWritesAfterFailureCannotRewriteSnapshot verifies that
// a partial failure freezes the committed snapshot, so retries arriving after
// the failure cannot replace it.
func TestCompositeFutureLateWritesAfterFailureCannotRewriteSnapshot(t *testing.T) {
	future, resolve := NewCompositeFuture[int](context.Background())

	resolve(0, 10, nil)
	versionBeforeFailure := future.Version()

	sampleErr := errors.New("sample error")
	resolve(1, 0, sampleErr)

	// Late retries of already committed and never committed branches alike.
	resolve(0, 99, nil)
	resolve(1, 20, nil)
	resolve(2, 30, nil)

	values, versions, err, version := future.Snapshot(3)

	assert.Equal(t, sampleErr, err)
	assert.True(t, version > versionBeforeFailure)
	assert.Equal(t, 10, values[0])
	assert.Equal(t, 0, values[1])
	assert.Equal(t, 0, values[2])
	assert.Equal(t, versionBeforeFailure, versions[0])
	assert.Equal(t, uint64(0), versions[1])
	assert.Equal(t, uint64(0), versions[2])
}

// TestCompositeFuturePartialFailureIsExplicit verifies Wait reports the failure
// even when the failing branch's index was retried (duplicates previously
// inflated the committed count and could report success).
func TestCompositeFuturePartialFailureIsExplicit(t *testing.T) {
	future, resolve := NewCompositeFuture[int](context.Background())

	resolve(0, 10, nil)
	resolve(0, 11, nil) // Retry of the same branch.

	go func() {
		time.Sleep(10 * time.Millisecond)
		resolve(1, 0, errors.New("branch 1 failed"))
	}()

	values, err := future.Wait(2)

	assert.Equal(t, "branch 1 failed", err.Error())
	assert.Equal(t, 10, values[0])
	assert.Equal(t, 0, values[1])
}

// TestCompositeFutureNoCallbacksAfterDone verifies Done closes and stays closed
// once the aggregation reaches a final state.
func TestCompositeFutureNoCallbacksAfterDone(t *testing.T) {
	future, resolve := NewCompositeFuture[int](context.Background())

	done := future.Done(1)

	resolve(0, 1, nil)

	select {
	case <-done:
	case <-time.After(250 * time.Millisecond):
		t.Fatal("Done did not close after the last branch committed")
	}

	// Late writes are rejected and cannot reopen or re-close Done.
	resolve(0, 2, nil)

	select {
	case <-done:
	default:
		t.Fatal("Done channel was replaced or reopened")
	}

	values, _, _, _ := future.Snapshot(1)
	assert.Equal(t, 1, values[0])
}
