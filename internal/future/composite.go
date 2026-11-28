package future

import (
	"context"
	"fmt"
	"sync"
)

type CompositeFutureResolver[V any] func(index int, value V, err error)

type compositeResolution[V any] struct {
	index int
	value V
}

type compositeErrorResolution struct {
	index int
	err   error
}

func (e *compositeErrorResolution) Error() string {
	return e.err.Error()
}

type waitListener struct {
	count int
	ch    chan struct{}
}

// CompositeFuture aggregates the resolutions of multiple tasks keyed by their
// submission index. Its state machine enforces a single cross-call invariant:
// a result that has not been committed must never become externally visible.
//
// State transitions (submit -> wait -> complete or cancel) are recoverable:
//   - each index can be committed at most once, so concurrent or retried
//     resolutions of the same index can never produce two final submissions;
//   - once the future is terminal (an error was committed or the context was
//     canceled), late resolutions are rejected and can no longer mutate the
//     committed snapshot, which is preserved as-is;
//   - waiters are always released, including when the parent context is
//     canceled without any further resolution, and observe an explicit failure
//     state together with the last committed snapshot.
type CompositeFuture[V any] struct {
	ctx         context.Context
	cancel      context.CancelCauseFunc
	resolutions map[int]compositeResolution[V]
	mutex       sync.Mutex
	listeners   []waitListener
}

func NewCompositeFuture[V any](ctx context.Context) (*CompositeFuture[V], CompositeFutureResolver[V]) {
	childCtx, cancel := context.WithCancelCause(ctx)

	future := &CompositeFuture[V]{
		ctx:         childCtx,
		cancel:      cancel,
		resolutions: make(map[int]compositeResolution[V]),
	}

	return future, future.resolve
}

func (f *CompositeFuture[V]) Done(count int) <-chan struct{} {
	f.mutex.Lock()

	// Return immediately if the context is already canceled or the count is
	// already reached with the committed snapshot.
	if len(f.resolutions) >= count || context.Cause(f.ctx) != nil {
		ch := make(chan struct{})
		close(ch)
		f.mutex.Unlock()
		return ch
	}

	// Register a listener that is released once enough resolutions are committed.
	ch := make(chan struct{})
	f.listeners = append(f.listeners, waitListener{
		count: count,
		ch:    ch,
	})
	f.mutex.Unlock()

	// The parent context can be canceled without any further resolution (e.g.
	// one branch never settles and the caller cancels), in which case the
	// listener above would never be notified. Bridge the context completion to
	// the returned channel so the failure state is always observable. The
	// goroutine exits as soon as either side settles, so it never outlives the
	// returned channel and does not keep the future reachable on success.
	go func() {
		select {
		case <-ch:
		case <-f.ctx.Done():
			close(ch)
		}
	}()

	return ch
}

func (f *CompositeFuture[V]) Context() context.Context {
	return f.ctx
}

func (f *CompositeFuture[V]) Cancel(cause error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	// Cancel the context. cancel is idempotent, so repeated or racing
	// cancellations (including Stop) can only confirm the terminal state and
	// can never replace an already committed cause.
	f.cancel(cause)

	// Notify listeners
	f.notifyListeners()
}

func (f *CompositeFuture[V]) Wait(count int) ([]V, error) {
	f.mutex.Lock()

	result, err := f.getResult(count)
	if result != nil || err != nil {
		f.mutex.Unlock()
		return result, err
	}

	// Register a listener
	ch := make(chan struct{})
	f.listeners = append(f.listeners, waitListener{
		count: count,
		ch:    ch,
	})

	f.mutex.Unlock()

	// Wait for the listener to be notified or the context to be canceled.
	// Listening on the context as well guarantees Wait returns an explicit
	// failure state even when no further resolution ever arrives (a branch
	// that never settles) instead of blocking forever.
	select {
	case <-ch:
	case <-f.ctx.Done():
	}

	f.mutex.Lock()
	defer f.mutex.Unlock()

	return f.getResult(count)
}

// resolve commits the result of a single branch. It is safe to call
// concurrently or repeatedly: only the first resolution of each index can be
// committed and become externally visible, every later attempt is discarded.
// After the future has reached a terminal state, late resolutions are rejected
// so the committed snapshot is preserved and can never be rewritten.
func (f *CompositeFuture[V]) resolve(index int, value V, err error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	if index < 0 {
		panic(fmt.Errorf("index must be greater than or equal to 0"))
	}

	// Once terminal, the snapshot is frozen: reject any late write instead of
	// mutating state that waiters may have already observed.
	if context.Cause(f.ctx) != nil {
		return
	}

	// An error transitions the future to a failed terminal state. The
	// offending value is never stored, so an uncommitted result can never be
	// observed through Wait.
	if err != nil {
		f.cancel(&compositeErrorResolution{
			index: index,
			err:   err,
		})
	} else if _, committed := f.resolutions[index]; !committed {
		// First resolution for this index wins; duplicates are dropped so a
		// single final submission exists per index even under retries.
		f.resolutions[index] = compositeResolution[V]{
			index: index,
			value: value,
		}
	}

	// Notify listeners
	f.notifyListeners()
}

func (f *CompositeFuture[V]) getResult(count int) (values []V, err error) {

	cause := context.Cause(f.ctx)

	// If we have enough results, return them
	if cause != nil || len(f.resolutions) >= count {
		// Build the snapshot from the committed resolutions. Each index maps
		// to at most one committed value, so duplicates can never overwrite a
		// slot or inflate the committed count.
		values = make([]V, count)
		for _, resolution := range f.resolutions {
			if resolution.index < count {
				values[resolution.index] = resolution.value
			}
		}
	}

	if cause == nil {
		return
	}

	if errorResolution, ok := cause.(*compositeErrorResolution); ok {
		// Unwrap the error resolution
		err = errorResolution.err
	} else if len(f.resolutions) < count {
		// If the context is canceled and we have collected enough results, return nil error
		// because we assume that context cancellation happened after the last resolution.
		err = cause
	}

	return
}

func (f *CompositeFuture[V]) notifyListeners() {

	err := context.Cause(f.ctx)
	committedCount := len(f.resolutions)

	// Notify listeners
	remaining := f.listeners[:0]
	for _, listener := range f.listeners {
		if err != nil || listener.count <= committedCount {
			close(listener.ch)
		} else {
			remaining = append(remaining, listener)
		}
	}
	f.listeners = remaining
}
