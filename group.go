package pond

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/alitto/pond/v2/internal/future"
)

var ErrGroupStopped = errors.New("task group stopped")

// TaskGroup represents a group of tasks that can be executed concurrently.
// The group can be waited on to block until all tasks have completed.
// If any of the tasks return an error, the group will return the first error encountered.
type TaskGroup interface {

	// Submits a task to the group.
	Submit(tasks ...func()) TaskGroup

	// Submits a task to the group that can return an error.
	SubmitErr(tasks ...func() error) TaskGroup

	// Waits for all tasks in the group to complete.
	// If any of the tasks return an error, the group will return the first error encountered.
	// If the context is cancelled, the group will return the context error.
	// If the group is stopped, the group will return ErrGroupStopped.
	// If a task is running when the context is cancelled or the group is stopped, the task will be allowed to complete before returning.
	Wait() error

	// Returns a channel that is closed when all tasks in the group have completed, a task returns an error, or the group is stopped.
	Done() <-chan struct{}

	// Stops the group and cancels all remaining tasks. Running tasks are not interrupted.
	Stop()

	// Returns the context associated with this group.
	// This context will be cancelled when either the parent context is cancelled
	// or any task in the group returns an error, whichever comes first.
	Context() context.Context
}

// ResultTaskGroup represents a group of tasks that can be executed concurrently.
// As opposed to TaskGroup, the tasks in a ResultTaskGroup yield a result.
// The group can be waited on to block until all tasks have completed.
// If any of the tasks return an error, the group will return the first error encountered.
type ResultTaskGroup[O any] interface {

	// Submits a task to the group.
	Submit(tasks ...func() O) ResultTaskGroup[O]

	// Submits a task to the group that can return an error.
	SubmitErr(tasks ...func() (O, error)) ResultTaskGroup[O]

	// Waits for all tasks in the group to complete and returns the results of each task in the order they were submitted.
	// If any of the tasks return an error, the group will return the first error encountered.
	// If the context is cancelled, the group will return the context error.
	// If the group is stopped, the group will return ErrGroupStopped.
	// If a task is running when the context is cancelled or the group is stopped, the task will be allowed to complete before returning.
	Wait() ([]O, error)

	// Returns a channel that is closed when all tasks in the group have completed, a task returns an error, or the group is stopped.
	Done() <-chan struct{}

	// Stops the group and cancels all remaining tasks. Running tasks are not interrupted.
	Stop()
}

// errTaskExited is committed for a child whose goroutine exited without ever
// returning an outcome (e.g. runtime.Goexit). It turns an otherwise silent
// branch into an explicit, recoverable failure instead of a hanging group.
var errTaskExited = errors.New("task exited without completing")

// result is the intermediate value exchanged between a child task and the
// result aggregation. Version is the aggregation version at which the outcome
// was committed, so both sides can reject an outcome produced by a superseded
// attempt (a stale marker) instead of letting it overwrite newer state.
type result[O any] struct {
	Output  O
	Err     error
	Version uint64
}

// SetVersion is called by the composite future while it still holds its lock,
// so the version is attached atomically with the commit. It is the only
// mutable field of an otherwise immutable committed outcome.
func (r *result[O]) SetVersion(version uint64) {
	r.Version = version
}

// TaskGroupSnapshot is a consistent, versioned view of a group's aggregation.
// It exposes the last committed state so a caller can decide which steps still
// need to be resumed after a partial failure.
type TaskGroupSnapshot[O any] struct {
	// Results holds the committed output of each submitted task, in submission
	// order. Entries with Committed[i] == false keep the zero value.
	Results []O

	// Committed reports whether the task at the same index produced a final
	// outcome that is part of this snapshot.
	Committed []bool

	// Versions holds the aggregation version at which each task's output was
	// committed. It is 0 for tasks that are not committed.
	Versions []uint64

	// Version is the aggregation version of the whole snapshot.
	Version uint64

	// Err is the terminal error observed at Version, if any.
	Err error
}

// Partial reports whether the snapshot represents a partial failure: the group
// is in a failure state but at least one submitted task has no committed
// outcome. Such a group can be resumed from the committed entries.
func (s TaskGroupSnapshot[O]) Partial() bool {
	if s.Err == nil {
		return false
	}

	for _, committed := range s.Committed {
		if !committed {
			return true
		}
	}

	return false
}

// Uncommitted returns the indices of the submitted tasks that have no final
// outcome in this snapshot. They are the steps a caller can safely resubmit
// when resuming from this snapshot.
func (s TaskGroupSnapshot[O]) Uncommitted() []int {
	var indices []int
	for i, committed := range s.Committed {
		if !committed {
			indices = append(indices, i)
		}
	}
	return indices
}

// SnapshotTaskGroup is an optional interface implemented by task groups that
// expose their committed aggregation state. It is intentionally separate from
// TaskGroup/ResultTaskGroup so existing callers are unaffected.
type SnapshotTaskGroup[O any] interface {
	// Snapshot returns the last committed aggregation state without blocking.
	Snapshot() TaskGroupSnapshot[O]
}

type abstractTaskGroup[T func() | func() O, E func() error | func() (O, error), O any] struct {
	pool           *pool
	nextIndex      atomic.Int64
	taskWaitGroup  sync.WaitGroup
	future         *future.CompositeFuture[*result[O]]
	futureResolver future.CompositeFutureResolver[*result[O]]
}

func (g *abstractTaskGroup[T, E, O]) Done() <-chan struct{} {
	return g.future.Done(int(g.nextIndex.Load()))
}

func (g *abstractTaskGroup[T, E, O]) Stop() {
	g.future.Cancel(ErrGroupStopped)
}

func (g *abstractTaskGroup[T, E, O]) Context() context.Context {
	return g.future.Context()
}

func (g *abstractTaskGroup[T, E, O]) Submit(tasks ...T) *abstractTaskGroup[T, E, O] {
	for _, task := range tasks {
		g.submit(task)
	}

	return g
}

func (g *abstractTaskGroup[T, E, O]) SubmitErr(tasks ...E) *abstractTaskGroup[T, E, O] {
	for _, task := range tasks {
		g.submit(task)
	}

	return g
}

func (g *abstractTaskGroup[T, E, O]) submit(task any) {
	index := int(g.nextIndex.Add(1) - 1)

	g.taskWaitGroup.Add(1)

	// Submission is only allowed while the group is not terminal. Once the
	// group has been stopped, failed or its context has been canceled, the new
	// index is accounted for but no work is enqueued: a closed group must not
	// schedule further callbacks against the pool. The terminal aggregation
	// keeps its already committed snapshot, and Wait reports the existing
	// terminal error.
	if g.future.Context().Err() != nil {
		g.taskWaitGroup.Done()
		return
	}

	// resolved records whether this child committed an outcome. It is only
	// touched by the child goroutine (or the submitting goroutine on a failed
	// submission), so no synchronization is needed.
	resolved := false

	exec := func() error {
		defer g.taskWaitGroup.Done()

		// A child that exits without returning (e.g. runtime.Goexit) must not
		// leave an index forever pending: commit an explicit failure so the
		// aggregation reaches a final state and Wait/Done are released. The
		// resolver is idempotent per index, so this can never produce a second
		// final outcome for the same logical branch.
		defer func() {
			if !resolved {
				err := errTaskExited
				if ctxErr := g.future.Context().Err(); ctxErr != nil {
					err = errors.Join(ErrContextCanceled, ctxErr)
				}
				g.futureResolver(index, &result[O]{
					Err: err,
				}, err)
			}
		}()

		// Check if the context has been cancelled to prevent running tasks that are not needed
		if err := g.future.Context().Err(); err != nil {
			// Wrap the error with the context canceled error to reflect that the task was canceled.
			err = errors.Join(ErrContextCanceled, err)

			resolved = true
			g.futureResolver(index, &result[O]{
				Err: err,
			}, err)

			return err
		}

		// Invoke the task
		output, err := invokeTask[O](task, g.pool.panicRecovery)

		resolved = true
		g.futureResolver(index, &result[O]{
			Output: output,
			Err:    err,
		}, err)

		return err
	}

	err := g.pool.submit(exec, g.pool.nonBlocking)

	if err != nil {
		resolved = true
		g.taskWaitGroup.Done()

		g.futureResolver(index, &result[O]{
			Err: err,
		}, err)
	}
}

// snapshot builds a TaskGroupSnapshot from the committed aggregation state.
// Values without a final outcome keep the zero value and are marked as not
// committed, so a caller can resume exactly those steps from this snapshot.
func (g *abstractTaskGroup[T, E, O]) snapshot() TaskGroupSnapshot[O] {
	count := int(g.nextIndex.Load())

	results, _, err, version := g.future.Snapshot(count)

	snapshot := TaskGroupSnapshot[O]{
		Results:   make([]O, count),
		Committed: make([]bool, count),
		Versions:  make([]uint64, count),
		Version:   version,
		Err:       err,
	}

	for i, result := range results {
		if result != nil {
			snapshot.Results[i] = result.Output
			snapshot.Committed[i] = true
			// The version marker travels with the intermediate result from the
			// child through the aggregation, so the snapshot reports the exact
			// version at which each entry was committed.
			snapshot.Versions[i] = result.Version
		}
	}

	return snapshot
}

type taskGroup struct {
	abstractTaskGroup[func(), func() error, struct{}]
}

func (g *taskGroup) Submit(tasks ...func()) TaskGroup {
	g.abstractTaskGroup.Submit(tasks...)
	return g
}

func (g *taskGroup) SubmitErr(tasks ...func() error) TaskGroup {
	g.abstractTaskGroup.SubmitErr(tasks...)
	return g
}

func (g *taskGroup) Wait() error {
	_, err := g.future.Wait(int(g.nextIndex.Load()))
	// This wait group could reach zero before the future is resolved if called in between tasks being submitted and the future being resolved.
	// That's why we wait for the future to be resolved before waiting for the wait group.
	g.taskWaitGroup.Wait()

	// The aggregated error and the committed entries observed through Snapshot
	// come from the same versioned state, so a caller can resume exactly the
	// steps reported by Snapshot().Uncommitted().
	return err
}

// Snapshot returns the last committed aggregation state without blocking.
func (g *taskGroup) Snapshot() TaskGroupSnapshot[struct{}] {
	return g.snapshot()
}

type resultTaskGroup[O any] struct {
	abstractTaskGroup[func() O, func() (O, error), O]
}

func (g *resultTaskGroup[O]) Submit(tasks ...func() O) ResultTaskGroup[O] {
	g.abstractTaskGroup.Submit(tasks...)
	return g
}

func (g *resultTaskGroup[O]) SubmitErr(tasks ...func() (O, error)) ResultTaskGroup[O] {
	g.abstractTaskGroup.SubmitErr(tasks...)
	return g
}

func (g *resultTaskGroup[O]) Wait() ([]O, error) {
	results, err := g.future.Wait(int(g.nextIndex.Load()))

	// This wait group could reach zero before the future is resolved if called in between tasks being submitted and the future being resolved.
	// That's why we wait for the future to be resolved before waiting for the wait group.
	g.taskWaitGroup.Wait()

	values := make([]O, len(results))

	for i, result := range results {
		if result != nil {
			values[i] = result.Output
		}
	}

	return values, err
}

// Snapshot returns the last committed aggregation state without blocking.
func (g *resultTaskGroup[O]) Snapshot() TaskGroupSnapshot[O] {
	return g.snapshot()
}

func newTaskGroup(pool *pool, ctx context.Context) TaskGroup {
	future, futureResolver := future.NewCompositeFuture[*result[struct{}]](ctx)

	return &taskGroup{
		abstractTaskGroup: abstractTaskGroup[func(), func() error, struct{}]{
			pool:           pool,
			future:         future,
			futureResolver: futureResolver,
		},
	}
}

func newResultTaskGroup[O any](pool *pool, ctx context.Context) ResultTaskGroup[O] {
	future, futureResolver := future.NewCompositeFuture[*result[O]](ctx)

	return &resultTaskGroup[O]{
		abstractTaskGroup: abstractTaskGroup[func() O, func() (O, error), O]{
			pool:           pool,
			future:         future,
			futureResolver: futureResolver,
		},
	}
}
