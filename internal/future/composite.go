package future

import (
	"context"
	"fmt"
	"sync"
)

// CompositeFutureResolver commits the outcome of a single branch identified by
// its index. The index is the branch's stable identity: within one composite
// future every index maps to at most one final outcome.
type CompositeFutureResolver[V any] func(index int, value V, err error)

// Versioned is implemented by values that want to record the aggregation
// version at which they were committed. The setter is invoked while the
// composite future holds its lock, so the value and its version are published
// atomically to every waiter.
type Versioned interface {
	SetVersion(version uint64)
}

// compositeResolution is the outcome committed for a single branch. version is
// the aggregation version at which the outcome became visible. Committed
// entries are immutable once written.
type compositeResolution[V any] struct {
	index   int
	value   V
	version uint64
}

type compositeErrorResolution struct {
	index int
	err   error
}

func (e *compositeErrorResolution) Error() string {
	return e.err.Error()
}

// CompositeFuture aggregates the outcomes of multiple branches identified by
// their submission index. It implements a small versioned state machine so the
// task group and its result aggregation always observe the same intermediate
// state:
//
//   - every committed outcome bumps version, which increases monotonically;
//   - an index can commit at most once, so concurrent retries of the same
//     logical branch cannot produce two final outcomes or overwrite the first;
//   - a failure (or an explicit Cancel) makes the future terminal and freezes
//     the snapshot committed at or before that version. Resolutions that arrive
//     afterwards are discarded instead of mutating visible state, which lets a
//     caller resume from the last committed snapshot;
//   - waiters are always released, including when the context completes without
//     any further resolution, and always re-read the latest committed snapshot.
type CompositeFuture[V any] struct {
	ctx    context.Context
	cancel context.CancelCauseFunc

	mutex     sync.Mutex
	committed map[int]compositeResolution[V]
	version   uint64

	// changed is closed and replaced whenever the committed state changes. It
	// is a broadcast channel: waiters snapshot the current channel under the
	// mutex and re-check the state after it is closed, so no waiter can miss a
	// state transition or be notified with an older state.
	changed chan struct{}
}

func NewCompositeFuture[V any](ctx context.Context) (*CompositeFuture[V], CompositeFutureResolver[V]) {
	childCtx, cancel := context.WithCancelCause(ctx)

	future := &CompositeFuture[V]{
		ctx:       childCtx,
		cancel:    cancel,
		committed: make(map[int]compositeResolution[V]),
		changed:   make(chan struct{}),
	}

	return future, future.resolve
}

func (f *CompositeFuture[V]) Done(count int) <-chan struct{} {
	done := make(chan struct{})

	f.mutex.Lock()
	settled := f.settled(count)
	f.mutex.Unlock()

	if settled {
		close(done)
		return done
	}

	// Wait for the requested number of branches to commit or for the future to
	// become terminal. The goroutine exits as soon as it closes done, so no
	// callback or timer keeps running after the group reaches a final state.
	go func() {
		for {
			f.mutex.Lock()
			settled := f.settled(count)
			changed := f.changed
			f.mutex.Unlock()

			if settled {
				close(done)
				return
			}

			// The context can complete without any further resolution (e.g. one
			// branch never settles and the caller cancels). Listening on it as
			// well guarantees Done never blocks after the group is closed.
			select {
			case <-changed:
			case <-f.ctx.Done():
			}
		}
	}()

	return done
}

func (f *CompositeFuture[V]) Context() context.Context {
	return f.ctx
}

func (f *CompositeFuture[V]) Cancel(cause error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	// CancelCauseFunc is idempotent: repeated or racing cancellations (Stop,
	// caller cancellation) can only confirm the terminal state and can never
	// replace an already committed cause.
	f.terminate(cause)
}

// Version returns the current aggregation version. It increases monotonically
// every time the committed state changes.
func (f *CompositeFuture[V]) Version() uint64 {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	return f.version
}

func (f *CompositeFuture[V]) Wait(count int) ([]V, error) {
	for {
		f.mutex.Lock()

		values, err, ready := f.result(count)
		if ready {
			f.mutex.Unlock()
			return values, err
		}

		// Capture the broadcast channel for the current version. After waking
		// up, the loop re-reads the committed state, so Wait can never return a
		// snapshot older than the state that released it.
		changed := f.changed
		f.mutex.Unlock()

		// Listening on the context as well guarantees Wait returns an explicit
		// failure state even when no further resolution ever arrives (a branch
		// that never settles) instead of blocking forever.
		select {
		case <-changed:
		case <-f.ctx.Done():
		}
	}
}

// Snapshot returns a copy of the committed state without blocking. versions[i]
// is the aggregation version at which branch i committed its output, or 0 if
// the branch has no committed output in this snapshot.
func (f *CompositeFuture[V]) Snapshot(count int) (values []V, versions []uint64, err error, version uint64) {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	version = f.version
	values = make([]V, count)
	versions = make([]uint64, count)

	for _, resolution := range f.committed {
		if resolution.index >= 0 && resolution.index < count {
			values[resolution.index] = resolution.value
			versions[resolution.index] = resolution.version
		}
	}

	err = f.committedErr(count)

	return
}

// resolve commits the result of a single branch. It is safe to call
// concurrently or repeatedly: only the first resolution of each index can be
// committed and become externally visible, every later attempt is discarded.
// After the future has reached a terminal state, late resolutions are rejected
// so the committed snapshot is preserved and can never be rewritten.
func (f *CompositeFuture[V]) resolve(index int, value V, err error) {
	if index < 0 {
		panic(fmt.Errorf("index must be greater than or equal to 0"))
	}

	f.mutex.Lock()
	defer f.mutex.Unlock()

	// A terminal future is frozen. Any resolution that arrives now belongs to a
	// superseded attempt and must not overwrite the snapshot that waiters may
	// already have observed.
	if context.Cause(f.ctx) != nil {
		return
	}

	// The index is the branch's stable identity: first final outcome wins. A
	// concurrent or retried resolution of the same branch is discarded instead
	// of committing a second outcome for the same logical operation.
	if _, committed := f.committed[index]; committed {
		return
	}

	if err != nil {
		// An error transitions the future to a failed terminal state. The
		// offending value is never stored, so an uncommitted result can never be
		// observed through Wait.
		f.terminate(&compositeErrorResolution{
			index: index,
			err:   err,
		})
		return
	}

	// First resolution for this index wins; the entry records the version at
	// which it became part of the aggregation.
	f.version++
	if versioned, ok := any(value).(Versioned); ok {
		versioned.SetVersion(f.version)
	}
	f.committed[index] = compositeResolution[V]{
		index:   index,
		value:   value,
		version: f.version,
	}

	f.broadcast()
}

// settled reports whether Wait(count) can return without blocking. The caller
// must hold f.mutex.
func (f *CompositeFuture[V]) settled(count int) bool {
	return context.Cause(f.ctx) != nil || f.committedCount(count) >= count
}

// committedCount returns the number of committed branches whose index is below
// count. Indices outside the requested range cannot satisfy a wait, so they are
// never counted as final submissions.
func (f *CompositeFuture[V]) committedCount(count int) int {
	committed := 0
	for _, resolution := range f.committed {
		if resolution.index >= 0 && resolution.index < count {
			committed++
		}
	}
	return committed
}

// committedErr returns the terminal error visible at the current state. The
// caller must hold f.mutex.
func (f *CompositeFuture[V]) committedErr(count int) error {
	cause := context.Cause(f.ctx)
	if cause == nil {
		return nil
	}

	if errorResolution, ok := cause.(*compositeErrorResolution); ok {
		// Unwrap the error resolution
		return errorResolution.err
	}

	if f.committedCount(count) >= count {
		// If the context is canceled and we have collected enough results,
		// return nil error because we assume that context cancellation happened
		// after the last resolution.
		return nil
	}

	return cause
}

// result builds a snapshot of the aggregation at the current version. ready is
// false while more outcomes are needed and the future is not terminal. The
// caller must hold f.mutex.
func (f *CompositeFuture[V]) result(count int) (values []V, err error, ready bool) {
	if !f.settled(count) {
		return nil, nil, false
	}

	// Build the snapshot from the committed resolutions. Each index maps to at
	// most one committed value, so duplicates can never overwrite a slot or
	// inflate the committed count.
	values = make([]V, count)
	for _, resolution := range f.committed {
		if resolution.index >= 0 && resolution.index < count {
			values[resolution.index] = resolution.value
		}
	}

	return values, f.committedErr(count), true
}

// terminate moves the future to its terminal state. The first cause wins; any
// later call only re-broadcasts the already-frozen state. The caller must hold
// f.mutex.
func (f *CompositeFuture[V]) terminate(cause error) {
	if context.Cause(f.ctx) != nil {
		return
	}

	f.version++
	f.cancel(cause)
	f.broadcast()
}

// broadcast wakes every waiter registered for the current version. The caller
// must hold f.mutex.
func (f *CompositeFuture[V]) broadcast() {
	close(f.changed)
	f.changed = make(chan struct{})
}
