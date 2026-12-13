package triflestats

import (
	"context"
	"errors"
	"fmt"
	"log"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultBufferSize = 256
)

// BufferOptions configures buffered write behavior.
type BufferOptions struct {
	DisableSystemTracking bool
	Duration              time.Duration
	Size                  int
	Aggregate             bool
	Async                 bool
}

type bufferedAction struct {
	operation string
	keys      []Key
	values    map[string]any
	count     int64
}

// Buffer batches write operations and flushes them by size and/or time.
type Buffer struct {
	driver         WriteStorage
	systemTracking bool
	batchAggregate bool

	duration  time.Duration
	size      int
	aggregate bool
	async     bool

	flushMu        sync.Mutex
	mu             sync.Mutex
	actionsBySig   map[string]int
	actionsLinear  []bufferedAction
	operationCount int
	closed         bool

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewBuffer creates a write buffer for a driver.
func NewBuffer(driver WriteStorage, opts BufferOptions) *Buffer {
	duration := normalizeBufferDuration(opts.Duration)
	size := normalizeBufferSize(opts.Size)
	aggregate := opts.Aggregate && supportsBufferAggregation(driver) && !batchFlush(driver)

	b := &Buffer{
		driver:         driver,
		systemTracking: !opts.DisableSystemTracking,
		batchAggregate: opts.Aggregate,
		duration:       duration,
		size:           size,
		aggregate:      aggregate,
		async:          opts.Async,
	}
	b.resetQueueLocked()
	if b.async && b.duration > 0 {
		b.startWorker()
	}
	return b
}

// Inc enqueues an increment operation. The context is accepted for interface
// compatibility but ignored: writes are dispatched later by Flush.
func (b *Buffer) Inc(_ context.Context, keys []Key, values map[string]any) error {
	return b.enqueue("inc", keys, values)
}

// Set enqueues a set operation. The context is accepted for interface
// compatibility but ignored: writes are dispatched later by Flush.
func (b *Buffer) Set(_ context.Context, keys []Key, values map[string]any) error {
	return b.enqueue("set", keys, values)
}

// Flush drains queued operations and writes them to the driver. Every drained
// action is attempted; failures are collected and returned joined.
func (b *Buffer) Flush() error {
	b.flushMu.Lock()
	defer b.flushMu.Unlock()

	actions := b.drainActions()
	if len(actions) == 0 {
		return nil
	}
	if batchFlush(b.driver) {
		return b.driver.(updateWriter).writeUpdates(context.Background(), prepareBatch(actions, b.systemTracking, b.batchAggregate))
	}
	var errs []error
	for _, action := range actions {
		if err := b.dispatchAction(action); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Shutdown stops the worker and flushes outstanding operations.
func (b *Buffer) Shutdown() error {
	if b == nil {
		return nil
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	stopCh := b.stopCh
	b.stopCh = nil
	b.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
		b.wg.Wait()
	}
	return b.Flush()
}

func (b *Buffer) enqueue(operation string, keys []Key, values map[string]any) error {
	if b == nil {
		return fmt.Errorf("buffer is nil")
	}
	if len(keys) == 0 || len(values) == 0 {
		return nil
	}

	shouldFlush := false
	// Canonicalize logical fields before merging alternate public path spellings.
	values = EscapePathKeys(Unpack(Pack(values)))
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return fmt.Errorf("buffer is closed")
	}
	b.storeActionLocked(operation, keys, values)
	shouldFlush = b.operationCount >= b.size
	b.mu.Unlock()

	if shouldFlush {
		return b.Flush()
	}
	return nil
}

func (b *Buffer) storeActionLocked(operation string, keys []Key, values map[string]any) {
	if b.aggregate {
		sig := signatureFor(operation, keys)
		if index, ok := b.actionsBySig[sig]; ok {
			existing := &b.actionsLinear[index]
			switch operation {
			case "inc":
				existing.values = mergeIncrement(existing.values, values)
			case "set":
				existing.values = cloneMap(values)
			}
			existing.count++
			b.operationCount++
			return
		}

		b.actionsBySig[sig] = len(b.actionsLinear)
		b.actionsLinear = append(b.actionsLinear, bufferedAction{
			operation: operation,
			keys:      cloneKeys(keys),
			values:    cloneMap(values),
			count:     1,
		})
		b.operationCount++
		return
	}

	b.actionsLinear = append(b.actionsLinear, bufferedAction{
		operation: operation,
		keys:      cloneKeys(keys),
		values:    cloneMap(values),
		count:     1,
	})
	b.operationCount++
}

func (b *Buffer) drainActions() []bufferedAction {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.operationCount == 0 {
		return nil
	}

	actions := b.actionsLinear
	b.resetQueueLocked()
	return actions
}

func (b *Buffer) resetQueueLocked() {
	b.actionsBySig = map[string]int{}
	b.actionsLinear = []bufferedAction{}
	b.operationCount = 0
}

func (b *Buffer) dispatchAction(action bufferedAction) error {
	storage := immediateStorage{driver: b.driver, systemTracking: b.systemTracking}
	return storage.write(context.Background(), action)
}

func (b *Buffer) startWorker() {
	stopCh := make(chan struct{})
	b.stopCh = stopCh
	b.wg.Add(1)

	go func(stop <-chan struct{}) {
		defer b.wg.Done()
		ticker := time.NewTicker(b.duration)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				if err := b.Flush(); err != nil {
					log.Printf("Trifle Stats flush failed: %v", err)
				}
			case <-stop:
				return
			}
		}
	}(stopCh)
}

func (b *Buffer) matches(driver WriteStorage, duration time.Duration, size int, aggregate, async, disableSystemTracking bool) bool {
	if b == nil {
		return false
	}

	normalizedDuration := normalizeBufferDuration(duration)
	normalizedSize := normalizeBufferSize(size)
	normalizedAggregate := aggregate && supportsBufferAggregation(driver) && !batchFlush(driver)

	b.mu.Lock()
	defer b.mu.Unlock()
	return sameDriver(b.driver, driver) &&
		b.duration == normalizedDuration &&
		b.size == normalizedSize &&
		b.aggregate == normalizedAggregate &&
		b.async == async && b.systemTracking == !disableSystemTracking && b.batchAggregate == aggregate
}

func normalizeBufferDuration(value time.Duration) time.Duration {
	if value <= 0 {
		return 0
	}
	return value
}

func normalizeBufferSize(value int) int {
	if value <= 0 {
		return defaultBufferSize
	}
	return value
}

func supportsBufferAggregation(driver WriteStorage) bool {
	if _, ok := driver.(updateWriter); ok {
		return true
	}
	_, process := driver.(*ProcessDriver)
	return process
}

func sameDriver(a, b WriteStorage) bool {
	if a == nil || b == nil {
		return a == b
	}

	va := reflect.ValueOf(a)
	vb := reflect.ValueOf(b)
	if va.IsValid() && vb.IsValid() && va.Type() == vb.Type() {
		switch va.Kind() {
		case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
			return va.Pointer() == vb.Pointer()
		}
	}
	return reflect.DeepEqual(a, b)
}

func signatureFor(operation string, keys []Key) string {
	parts := make([]string, 0, len(keys)+1)
	parts = append(parts, operation)
	for _, key := range keys {
		at := ""
		if key.At != nil {
			at = strconv.FormatInt(key.At.Unix(), 10)
		}
		parts = append(parts, strings.Join([]string{
			key.Prefix,
			key.Key,
			key.Granularity,
			at,
			key.SystemTrackingKey(),
		}, ":"))
	}
	return strings.Join(parts, "|")
}

func cloneKeys(keys []Key) []Key {
	out := make([]Key, 0, len(keys))
	for _, key := range keys {
		clone := key
		if key.At != nil {
			atCopy := *key.At
			clone.At = &atCopy
		}
		out = append(out, clone)
	}
	return out
}

func cloneMap(values map[string]any) map[string]any {
	if values == nil {
		return map[string]any{}
	}
	out := make(map[string]any, len(values))
	for key, value := range values {
		out[key] = cloneValue(value)
	}
	return out
}

func cloneValue(value any) any {
	switch node := value.(type) {
	case map[string]any:
		return cloneMap(node)
	case []any:
		out := make([]any, len(node))
		for i, value := range node {
			out[i] = cloneValue(value)
		}
		return out
	default:
		return node
	}
}

func mergeIncrement(current, incoming map[string]any) map[string]any {
	out := cloneMap(current)
	for key, value := range incoming {
		switch node := value.(type) {
		case map[string]any:
			existing, _ := out[key].(map[string]any)
			out[key] = mergeIncrement(existing, node)
		default:
			next := cloneValue(node)
			if delta, ok := toFloat(node); ok {
				base := 0.0
				if existing, ok := toFloat(out[key]); ok {
					base = existing
				}
				next = base + delta
			}
			out[key] = next
		}
	}
	return out
}
