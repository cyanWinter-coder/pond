package future

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alitto/pond/v2/internal/assert"
)

func TestCompositeFutureWait(t *testing.T) {
	future, resolve := NewCompositeFuture[string](context.Background())

	resolve(0, "output1", nil)
	resolve(1, "output2", nil)
	resolve(2, "output3", nil)

	outputs, err := future.Wait(3)

	assert.Equal(t, nil, err)
	assert.Equal(t, 3, len(outputs))
	assert.Equal(t, "output1", outputs[0])
	assert.Equal(t, "output2", outputs[1])
	assert.Equal(t, "output3", outputs[2])
}

func TestCompositeFutureWaitWithError(t *testing.T) {
	future, resolve := NewCompositeFuture[string](context.Background())

	sampleErr := errors.New("sample error")
	resolve(0, "output1", nil)
	resolve(1, "output2", nil)
	resolve(2, "output3", sampleErr)

	outputs, err := future.Wait(3)

	assert.Equal(t, sampleErr, err)
	assert.Equal(t, 3, len(outputs))
	assert.Equal(t, "output1", outputs[0])
	assert.Equal(t, "output2", outputs[1])
	assert.Equal(t, "", outputs[2])
}

func TestCompositeFutureWaitWithCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	future, resolve := NewCompositeFuture[string](ctx)

	cancel()

	resolve(0, "output1", nil)

	_, err := future.Wait(1)

	assert.Equal(t, context.Canceled, err)
}

func TestCompositeFutureResolveWithIndexOutOfRange(t *testing.T) {
	_, resolve := NewCompositeFuture[string](context.Background())

	assert.PanicsWithError(t, "index must be greater than or equal to 0", func() {
		resolve(-1, "output1", nil)
	})
}

func TestCompositeFutureWithMultipleWait(t *testing.T) {
	future, resolve := NewCompositeFuture[string](context.Background())

	resolve(0, "output1", nil)

	outputs1, err := future.Wait(1)

	assert.Equal(t, nil, err)
	assert.Equal(t, 1, len(outputs1))
	assert.Equal(t, "output1", outputs1[0])

	resolve(1, "output2", nil)
	resolve(2, "output3", nil)

	outputs, err := future.Wait(3)

	assert.Equal(t, nil, err)
	assert.Equal(t, 3, len(outputs))
	assert.Equal(t, "output1", outputs[0])
	assert.Equal(t, "output2", outputs[1])
	assert.Equal(t, "output3", outputs[2])
}

func TestCompositeFutureWithErrorsAndMultipleWait(t *testing.T) {
	future, resolve := NewCompositeFuture[string](context.Background())

	sampleErr := errors.New("sample error")
	resolve(0, "output1", sampleErr)

	outputs1, err := future.Wait(1)

	assert.Equal(t, sampleErr, err)
	assert.Equal(t, 1, len(outputs1))
	assert.Equal(t, "", outputs1[0])

	resolve(1, "output2", nil)
	resolve(2, "output3", nil)

	outputs, err := future.Wait(3)

	assert.Equal(t, sampleErr, err)
	assert.Equal(t, 3, len(outputs))
	assert.Equal(t, "", outputs[0])
	assert.Equal(t, "", outputs[1])
	assert.Equal(t, "", outputs[2])
}

func TestCompositeFutureWaitBeforeResoluion(t *testing.T) {
	future, resolve := NewCompositeFuture[string](context.Background())

	go func() {
		time.Sleep(10 * time.Millisecond)
		resolve(0, "output1", nil)
	}()

	outputs, err := future.Wait(1)

	assert.Equal(t, nil, err)
	assert.Equal(t, 1, len(outputs))
	assert.Equal(t, "output1", outputs[0])
}

func TestCompositeFutureWaitBeforeContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	future, _ := NewCompositeFuture[string](ctx)

	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	outputs, err := future.Wait(1)

	assert.Equal(t, context.Canceled, err)
	assert.Equal(t, 1, len(outputs))
	assert.Equal(t, "", outputs[0])
}

func TestCompositeFutureWaitWithContextCanceledAfterResolution(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	future, resolve := NewCompositeFuture[string](ctx)

	resolve(0, "output1", nil)
	cancel()

	outputs, err := future.Wait(1)

	assert.Equal(t, nil, err)
	assert.Equal(t, 1, len(outputs))
	assert.Equal(t, "output1", outputs[0])
}

func TestCompositeFutureWithMultipleDone(t *testing.T) {
	future, resolve := NewCompositeFuture[string](context.Background())

	resolve(0, "output1", nil)

	outputs1, err := future.Wait(1)
	<-future.Done(1)

	assert.Equal(t, nil, err)
	assert.Equal(t, 1, len(outputs1))
	assert.Equal(t, "output1", outputs1[0])

	resolve(1, "output2", nil)
	resolve(2, "output3", nil)

	outputs, err := future.Wait(3)
	<-future.Done(3)

	assert.Equal(t, nil, err)
	assert.Equal(t, 3, len(outputs))
	assert.Equal(t, "output1", outputs[0])
	assert.Equal(t, "output2", outputs[1])
	assert.Equal(t, "output3", outputs[2])
}

func TestCompositeFutureWithErrorsAndMultipleDone(t *testing.T) {
	future, resolve := NewCompositeFuture[string](context.Background())

	sampleErr := errors.New("sample error")
	resolve(0, "output1", sampleErr)

	outputs1, err := future.Wait(1)
	<-future.Done(1)

	assert.Equal(t, sampleErr, err)
	assert.Equal(t, 1, len(outputs1))
	assert.Equal(t, "", outputs1[0])

	resolve(1, "output2", nil)
	resolve(2, "output3", nil)

	outputs, err := future.Wait(3)
	<-future.Done(3)

	assert.Equal(t, sampleErr, err)
	assert.Equal(t, 3, len(outputs))
}

func TestCompositeFutureCancel(t *testing.T) {
	future, resolve := NewCompositeFuture[string](context.Background())

	resolve(0, "output1", nil)

	sampleErr := errors.New("sample error")
	future.Cancel(sampleErr)

	outputs, err := future.Wait(1)

	assert.Equal(t, nil, err)
	assert.Equal(t, 1, len(outputs))
}

func TestCompositeFutureDuplicateResolutionCommitsFirstValue(t *testing.T) {
	future, resolve := NewCompositeFuture[string](context.Background())

	// Concurrent or retried resolutions of the same index must not produce
	// more than one final submission.
	resolve(0, "first", nil)
	resolve(0, "second", nil)
	resolve(0, "third", nil)

	outputs, err := future.Wait(1)

	assert.Equal(t, nil, err)
	assert.Equal(t, 1, len(outputs))
	assert.Equal(t, "first", outputs[0])
}

func TestCompositeFutureDuplicateResolutionDoesNotInflateCommittedCount(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	future, resolve := NewCompositeFuture[string](ctx)

	// A single settled branch retried multiple times must not satisfy a Wait
	// for two branches with a partial snapshot.
	resolve(0, "first", nil)
	resolve(0, "retry", nil)

	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	outputs, err := future.Wait(2)

	assert.Equal(t, context.Canceled, err)
	assert.Equal(t, 2, len(outputs))
	assert.Equal(t, "first", outputs[0])
	assert.Equal(t, "", outputs[1])
}

func TestCompositeFutureLateResolutionAfterErrorIsRejected(t *testing.T) {
	future, resolve := NewCompositeFuture[string](context.Background())

	sampleErr := errors.New("sample error")
	resolve(0, "", sampleErr)

	// Late, successful writes after the terminal failure must be discarded and
	// can never replace or augment the committed snapshot.
	resolve(1, "late", nil)

	outputs, err := future.Wait(2)

	assert.Equal(t, sampleErr, err)
	assert.Equal(t, 2, len(outputs))
	assert.Equal(t, "", outputs[0])
	assert.Equal(t, "", outputs[1])
}

func TestCompositeFutureLateResolutionAfterCancelIsRejected(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	future, resolve := NewCompositeFuture[string](ctx)

	resolve(0, "committed", nil)
	cancel()
	resolve(1, "late", nil)

	outputs, err := future.Wait(2)

	// The pre-cancellation snapshot is preserved, the late write is not visible.
	assert.Equal(t, context.Canceled, err)
	assert.Equal(t, 2, len(outputs))
	assert.Equal(t, "committed", outputs[0])
	assert.Equal(t, "", outputs[1])
}

func TestCompositeFutureDoneClosesOnContextCancelWithoutResolution(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	future, _ := NewCompositeFuture[string](ctx)

	done := future.Done(2)

	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	select {
	case <-done:
	case <-time.After(250 * time.Millisecond):
		t.Fatal("Done channel was not closed after context cancellation without resolution")
	}

	outputs, err := future.Wait(2)

	assert.Equal(t, context.Canceled, err)
	assert.Equal(t, 2, len(outputs))
}

func TestCompositeFutureSnapshotPreservedWhenBranchNeverSettles(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	future, resolve := NewCompositeFuture[string](ctx)

	resolve(0, "output1", nil)
	resolve(1, "output2", nil)

	// The third branch never settles; the caller gives up and cancels.
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	outputs, err := future.Wait(3)

	// Explicit failure state plus the last committed snapshot, untouched.
	assert.Equal(t, context.Canceled, err)
	assert.Equal(t, 3, len(outputs))
	assert.Equal(t, "output1", outputs[0])
	assert.Equal(t, "output2", outputs[1])
	assert.Equal(t, "", outputs[2])
}
