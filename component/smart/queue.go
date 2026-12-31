package smart

import "sync"

// operationQueue is an O(1) upsert operation queue keyed by the formatted DB
// key. It preserves the "latest operation wins" semantics of the legacy
// slice-based queue without rebuilding the whole queue on every write.
type operationQueue struct {
	mu    sync.RWMutex
	ops   map[string]StoreOperation
	order []string
}

func newOperationQueue() *operationQueue {
	return &operationQueue{ops: make(map[string]StoreOperation)}
}

var globalQueue = newOperationQueue()

func (q *operationQueue) reset() {
	q.mu.Lock()
	q.ops = make(map[string]StoreOperation)
	q.order = nil
	q.mu.Unlock()
}

func (q *operationQueue) len() int {
	q.mu.RLock()
	n := len(q.ops)
	q.mu.RUnlock()
	return n
}

// append inserts operations (upsert by key). When the queue reaches threshold
// it returns a snapshot of all pending operations and clears the queue.
func (q *operationQueue) append(operations []StoreOperation, threshold int) []StoreOperation {
	if len(operations) == 0 {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.ops == nil {
		q.ops = make(map[string]StoreOperation)
	}
	for i := range operations {
		op := operations[i]
		key := formatOperationKey(&op)
		if key == "" {
			continue
		}
		if _, exists := q.ops[key]; !exists {
			q.order = append(q.order, key)
		}
		q.ops[key] = op
	}
	if threshold > 0 && len(q.ops) >= threshold {
		snapshot := make([]StoreOperation, 0, len(q.ops))
		for _, key := range q.order {
			if op, ok := q.ops[key]; ok {
				snapshot = append(snapshot, op)
			}
		}
		q.ops = make(map[string]StoreOperation)
		q.order = nil
		return snapshot
	}
	return nil
}

func (q *operationQueue) get(key string) (StoreOperation, bool) {
	q.mu.RLock()
	op, ok := q.ops[key]
	q.mu.RUnlock()
	return op, ok
}

func (q *operationQueue) snapshot() []StoreOperation {
	q.mu.RLock()
	defer q.mu.RUnlock()
	res := make([]StoreOperation, 0, len(q.ops))
	for _, key := range q.order {
		if op, ok := q.ops[key]; ok {
			res = append(res, op)
		}
	}
	return res
}

func (q *operationQueue) drain(force bool, threshold int) []StoreOperation {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.ops) == 0 {
		return nil
	}
	if !force && len(q.ops) < threshold {
		return nil
	}
	res := make([]StoreOperation, 0, len(q.ops))
	for _, key := range q.order {
		if op, ok := q.ops[key]; ok {
			res = append(res, op)
		}
	}
	q.ops = make(map[string]StoreOperation)
	q.order = nil
	return res
}

// requeue restores operations that failed to persist. Entries already present
// in the queue (newer writes) are kept.
func (q *operationQueue) requeue(operations []StoreOperation) {
	if len(operations) == 0 {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.ops == nil {
		q.ops = make(map[string]StoreOperation)
	}
	for i := range operations {
		op := operations[i]
		key := formatOperationKey(&op)
		if key == "" {
			continue
		}
		if _, exists := q.ops[key]; exists {
			continue
		}
		q.ops[key] = op
		q.order = append(q.order, key)
	}
}

func (q *operationQueue) remove(shouldRemove func(StoreOperation) bool) {
	if shouldRemove == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	changed := false
	for key, op := range q.ops {
		if shouldRemove(op) {
			delete(q.ops, key)
			changed = true
		}
	}
	if changed {
		newOrder := q.order[:0]
		for _, key := range q.order {
			if _, ok := q.ops[key]; ok {
				newOrder = append(newOrder, key)
			}
		}
		q.order = newOrder
	}
}

func (q *operationQueue) filterConfig(config string) {
	q.remove(func(op StoreOperation) bool { return op.Config == config })
}

func (q *operationQueue) filterGroup(group, config string) {
	q.remove(func(op StoreOperation) bool { return op.Group == group && op.Config == config })
}

func (q *operationQueue) removeNodes(group, config string, nodeSet map[string]struct{}) {
	q.remove(func(op StoreOperation) bool {
		if op.Group != group || op.Config != config {
			return false
		}
		if op.Type == OpSavePrefetch || op.Type == OpSaveRanking {
			return true
		}
		_, found := nodeSet[op.Node]
		return found
	})
}
