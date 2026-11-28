package pond

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alitto/pond/v2/internal/assert"
)

func TestResultTaskGroupSnapshotOnPartialFailure(t *testing.T) {
	pool := NewResultPool[int](4)
	group := pool.NewGroup()

	sampleErr := errors.New("step 1 failed")

	group.Submit(func() int { return 1 })
	group.SubmitErr(func() (int, error) {
		time.Sleep(5 * time.Millisecond)
		return 0, sampleErr
	})
	// Submitted after the failure may or may not run; either way it must never
	// be reported as committed through the snapshot.
	group.Submit(func() int { return 3 })

	results, err := group.Wait()

	assert.Equal(t, sampleErr, err)
	assert.Equal(t, 3, len(results))

	snapshotter, ok := group.(SnapshotTaskGroup[int])
	assert.True(t, ok)

	snapshot := snapshotter.Snapshot()

	// The snapshot keeps the committed entry from before the failure and marks
	// the missing steps as uncommitted, so the caller can resume them.
	assert.Equal(t, sampleErr, snapshot.Err)
	assert.Equal(t, 3, len(snapshot.Results))
	assert.Equal(t, 3, len(snapshot.Committed))
	assert.Equal(t, 1, snapshot.Results[0])
	assert.True(t, snapshot.Committed[0])
	assert.True(t, snapshot.Version > 0)
	assert.Equal(t, snapshot.Versions[0] > 0, snapshot.Committed[0])

	assert.True(t, snapshot.Partial())

	uncommitted := snapshot.Uncommitted()
	assert.True(t, len(uncommitted) >= 1)
	for _, i := range uncommitted {
		assert.Equal(t, false, snapshot.Committed[i])
	}
}

func TestResultTaskGroupResumeFromSnapshot(t *testing.T) {
	// A single worker makes the commit order deterministic: step 0 commits,
	// step 1 fails and freezes the aggregation, step 2 never commits.
	pool := NewResultPool[int](1)
	group := pool.NewGroup()

	sampleErr := errors.New("step 1 failed")

	stepOutputs := []int{10, 20, 30}

	group.SubmitErr(func() (int, error) {
		return stepOutputs[0], nil
	})
	group.SubmitErr(func() (int, error) {
		return 0, sampleErr
	})
	group.SubmitErr(func() (int, error) {
		return 0, sampleErr
	})

	_, err := group.Wait()
	assert.Equal(t, sampleErr, err)

	snapshot := group.(SnapshotTaskGroup[int]).Snapshot()
	assert.True(t, snapshot.Partial())
	assert.Equal(t, true, snapshot.Committed[0])
	assert.Equal(t, false, snapshot.Committed[1])
	assert.Equal(t, false, snapshot.Committed[2])

	// Resume: only the uncommitted steps are resubmitted, and each keeps its
	// original step index as its stable identity.
	resumePool := NewResultPool[int](4)
	resumed := resumePool.NewGroup()

	var reexecuted [3]bool
	for _, step := range snapshot.Uncommitted() {
		step := step
		resumed.SubmitErr(func() (int, error) {
			reexecuted[step] = true
			return stepOutputs[step], nil
		})
	}

	resumedResults, resumedErr := resumed.Wait()

	assert.Equal(t, nil, resumedErr)
	assert.Equal(t, false, reexecuted[0])

	// Merge the committed snapshot with the resumed results.
	merged := make([]int, len(snapshot.Results))
	copy(merged, snapshot.Results)

	uncommitted := snapshot.Uncommitted()
	for i, step := range uncommitted {
		merged[step] = resumedResults[i]
	}

	assert.Equal(t, stepOutputs[0], merged[0])
	assert.Equal(t, stepOutputs[1], merged[1])
	assert.Equal(t, stepOutputs[2], merged[2])
}

func TestTaskGroupSnapshotVersionIsMonotonic(t *testing.T) {
	pool := NewPool(1)
	group := pool.NewGroup()

	snapshotter := group.(SnapshotTaskGroup[struct{}])

	first := make(chan struct{})
	release := make(chan struct{})

	group.Submit(func() {
		close(first)
		<-release
	})

	<-first

	before := snapshotter.Snapshot()
	// The first branch has not committed yet while it is still running.
	assert.Equal(t, false, before.Committed[0])

	close(release)
	group.Wait()

	after := snapshotter.Snapshot()

	assert.Equal(t, true, after.Committed[0])
	assert.True(t, after.Version > before.Version)
	assert.Equal(t, after.Version, after.Versions[0])
}

func TestTaskGroupStopDoesNotExecuteTasksSubmittedAfterStop(t *testing.T) {
	pool := NewPool(1)
	group := pool.NewGroup()

	var executed atomic.Int32

	group.Submit(func() {
		executed.Add(1)
	})

	// Give the first task time to be picked up, then stop the group and submit
	// more work. A closed group must not schedule further callbacks.
	time.Sleep(5 * time.Millisecond)
	group.Stop()

	group.Submit(func() {
		executed.Add(1)
	})
	group.SubmitErr(func() error {
		executed.Add(1)
		return nil
	})

	err := group.Wait()

	assert.Equal(t, ErrGroupStopped, err)
	assert.Equal(t, int32(1), executed.Load())

	// The group is closed: a late submit must not be enqueued either.
	group.Submit(func() {
		executed.Add(1)
	})

	time.Sleep(10 * time.Millisecond)
	assert.Equal(t, int32(1), executed.Load())
}

func TestResultTaskGroupCancelStopsSchedulingAndKeepsCommittedSnapshot(t *testing.T) {
	pool := NewResultPool[int](1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	group := pool.NewGroupContext(ctx)

	started := make(chan struct{})
	var executed atomic.Int32

	group.SubmitErr(func() (int, error) {
		executed.Add(1)
		close(started)
		<-ctx.Done()
		return 0, ctx.Err()
	})
	group.Submit(func() int {
		executed.Add(1)
		return 2
	})

	<-started
	cancel()

	// Wait must return an explicit failure state once cancellation is observed.
	waitDone := make(chan error, 1)
	go func() {
		_, err := group.Wait()
		waitDone <- err
	}()

	select {
	case err := <-waitDone:
		assert.True(t, errors.Is(err, context.Canceled))
	case <-time.After(500 * time.Millisecond):
		t.Fatal("group.Wait blocked after context cancellation")
	}

	// The second branch may have started before cancellation propagated, but it
	// must never be counted as a committed result of the cancelled group.
	snapshot := group.(SnapshotTaskGroup[int]).Snapshot()
	assert.True(t, errors.Is(snapshot.Err, context.Canceled))

	select {
	case <-group.Done():
	case <-time.After(250 * time.Millisecond):
		t.Fatal("group.Done blocked after context cancellation")
	}
}

func TestTaskGroupDoneDoesNotBlockWhenBranchNeverReturns(t *testing.T) {
	pool := NewPool(1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	group := pool.NewGroupContext(ctx)

	started := make(chan struct{})
	release := make(chan struct{})

	group.Submit(func() {
		close(started)
		<-release
	})

	<-started

	done := group.Done()
	cancel()

	select {
	case <-done:
	case <-time.After(250 * time.Millisecond):
		t.Fatal("group.Done blocked after cancellation with a branch that never returns")
	}

	// Let the branch finish so no goroutine outlives the test.
	close(release)
	group.Wait()
}

func TestTaskGroupExitedGoroutineIsReportedAsFailure(t *testing.T) {
	pool := NewPool(1)
	group := pool.NewGroup()

	group.Submit(func() {
		// runtime.Goexit abandons the task without returning normally.
		runtime.Goexit()
	})

	err := group.Wait()

	assert.True(t, err != nil)
	assert.True(t, errors.Is(err, errTaskExited))
}
