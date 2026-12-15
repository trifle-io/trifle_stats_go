package triflestats

import "context"

const systemKeyName = "__system__key__"

type writeUpdate struct {
	operation string
	key       Key
	values    map[string]any
}

type updateWriter interface {
	writeUpdates(context.Context, []writeUpdate) error
}

func batchFlush(driver WriteStorage) bool {
	_, ok := driver.(*MongoDriver)
	return ok
}

type immediateStorage struct {
	driver         WriteStorage
	systemTracking bool
}

func (s immediateStorage) Inc(ctx context.Context, keys []Key, values map[string]any) error {
	return s.write(ctx, bufferedAction{operation: "inc", keys: keys, values: values, count: 1})
}

func (s immediateStorage) Set(ctx context.Context, keys []Key, values map[string]any) error {
	return s.write(ctx, bufferedAction{operation: "set", keys: keys, values: values, count: 1})
}

func (s immediateStorage) write(ctx context.Context, action bufferedAction) error {
	driver, ok := s.driver.(updateWriter)
	if !ok {
		if action.operation == "inc" {
			return s.driver.Inc(ctx, action.keys, action.values)
		}
		return s.driver.Set(ctx, action.keys, action.values)
	}

	if len(Pack(action.values)) == 0 {
		return nil
	}
	if batchFlush(s.driver) {
		return driver.writeUpdates(ctx, prepareBatch([]bufferedAction{action}, s.systemTracking, false))
	}

	var updates []writeUpdate
	for _, key := range action.keys {
		updates = append(updates, writeUpdate{action.operation, key, action.values})
		if s.systemTracking {
			counter := counterUpdate(key)
			addSystemCount(counter.values, key.SystemTrackingKey(), action.count)
			updates = append(updates, counter)
		}
	}
	return driver.writeUpdates(ctx, updates)
}

func rawUpdates(operation string, keys []Key, values map[string]any) []writeUpdate {
	rows := make([]writeUpdate, 0, len(keys))
	if len(Pack(values)) != 0 {
		for _, key := range keys {
			rows = append(rows, writeUpdate{operation, key, values})
		}
	}
	return rows
}

type writeDestination struct {
	prefix, key, granularity string
	at                       int64
	hasTime                  bool
}

func destination(key Key) writeDestination {
	result := writeDestination{prefix: key.Prefix, key: key.Key, granularity: key.Granularity}
	if key.At != nil {
		result.at = key.At.UnixMilli()
		result.hasTime = true
	}
	return result
}

func prepareBatch(actions []bufferedAction, tracking, aggregate bool) []writeUpdate {
	var metrics, counters []writeUpdate
	pending := make(map[writeDestination]int)
	buckets := make(map[writeDestination]int)

	for _, action := range actions {
		// Buffer already normalized flat and escaped fields into a nested tree.
		values := action.values
		if len(values) == 0 {
			continue
		}
		mergeable := aggregate && action.operation == "inc" && numericTree(values)
		for _, key := range action.keys {
			dest := destination(key)
			if mergeable {
				index, exists := pending[dest]
				if exists && compatibleIncrements(metrics[index].values, values) {
					addIncrements(metrics[index].values, values)
				} else {
					pending[dest] = len(metrics)
					metrics = append(metrics, writeUpdate{"inc", key, cloneMap(values)})
				}
			} else {
				delete(pending, dest)
				metrics = append(metrics, writeUpdate{action.operation, key, values})
			}
			if !tracking {
				continue
			}

			counter := counterUpdate(key)
			bucket := destination(counter.key)
			counterIndex, found := buckets[bucket]
			if !found {
				counterIndex = len(counters)
				buckets[bucket] = counterIndex
				counters = append(counters, counter)
			}
			addSystemCount(counters[counterIndex].values, key.SystemTrackingKey(), action.count)
		}
	}
	return append(metrics, counters...)
}

func numericTree(values map[string]any) bool {
	for _, value := range values {
		if nested, ok := value.(map[string]any); ok {
			if !numericTree(nested) {
				return false
			}
		} else if _, ok := toFloat(value); !ok {
			return false
		}
	}
	return true
}

// Check every overlapping branch before mutating any part of the pending update.
func compatibleIncrements(current, incoming map[string]any) bool {
	for key, value := range incoming {
		existing, found := current[key]
		if !found {
			continue
		}
		left, leftMap := existing.(map[string]any)
		right, rightMap := value.(map[string]any)
		if leftMap != rightMap || (leftMap && !compatibleIncrements(left, right)) {
			return false
		}
	}
	return true
}

func addIncrements(current, incoming map[string]any) {
	for key, value := range incoming {
		existing, found := current[key]
		if !found {
			// A new branch must not be shared with another destination.
			current[key] = cloneValue(value)
		} else if nested, ok := value.(map[string]any); ok {
			addIncrements(existing.(map[string]any), nested)
		} else {
			current[key] = toFloatDefault(existing, 0) + toFloatDefault(value, 0)
		}
	}
}

func counterUpdate(key Key) writeUpdate {
	bucket := Key{Key: systemKeyName, Granularity: key.Granularity, At: key.At}
	return writeUpdate{"inc", bucket, map[string]any{"count": int64(0), "keys": map[string]any{}}}
}

func addSystemCount(data map[string]any, trackingKey string, count int64) {
	data["count"] = data["count"].(int64) + count
	keys := data["keys"].(map[string]any)
	field := EscapePathSegment(trackingKey)
	previous, _ := keys[field].(int64)
	keys[field] = previous + count
}
