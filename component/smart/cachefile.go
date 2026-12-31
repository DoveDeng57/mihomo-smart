package smart

import (
	"bytes"
	"errors"
	"math/rand"
	"strings"

	"github.com/metacubex/bbolt"
	"github.com/metacubex/mihomo/log"
)

// BatchSave 批量保存操作
func (s *Store) BatchSave(operations []StoreOperation) error {
	if len(operations) == 0 {
		return nil
	}
	if db == nil {
		return errors.New("DB Cache file load failed")
	}

	type writeEntry struct {
		key  string
		data []byte
	}

	writeIndex := make(map[string]int, len(operations))
	entries := make([]writeEntry, 0, len(operations))
	for i := range operations {
		key := formatOperationKey(&operations[i])
		if key == "" {
			continue
		}
		if idx, ok := writeIndex[key]; ok {
			entries[idx].data = operations[i].Data
			continue
		}
		writeIndex[key] = len(entries)
		entries = append(entries, writeEntry{key: key, data: operations[i].Data})
	}
	if len(entries) == 0 {
		return nil
	}

	var err error
	err = db.Batch(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketSmartStats)
		if bucket == nil {
			var err error
			bucket, err = tx.CreateBucketIfNotExists(bucketSmartStats)
			if err != nil {
				return err
			}
		}

		for _, entry := range entries {
			if err := bucket.Put([]byte(entry.key), entry.data); err != nil {
				return err
			}
		}

		return nil
	})

	if err != nil {
		log.Debugln("[SmartStore] Batch save operation failed: %v", err)
	}

	return err
}

// 刷新队列中的操作到数据库
func (s *Store) FlushQueue(force bool) {
	ops := drainGlobalQueue(force)
	if len(ops) == 0 {
		return
	}
	if err := s.BatchSave(ops); err != nil {
		globalQueue.requeue(ops)
		log.Warnln("[SmartStore] FlushQueue failed, %d operations requeued: %v", len(ops), err)
		return
	}
	if log.Level() <= log.DEBUG {
		log.Debugln("[SmartStore] Queue datas saved, operations: [%d]", len(ops))
	}
}

func matchKeyPrefix(key, queryPrefix string, strict bool) bool {
	if !strings.HasPrefix(key, queryPrefix) {
		return false
	}
	if strict && len(key) > len(queryPrefix) && key[len(queryPrefix)] != '/' {
		return false
	}
	return true
}

// GetSubBytesByPath returns the latest value of the entries under the given
// DB key prefix, merging pending queue operations over the DB content.
func (s *Store) GetSubBytesByPath(prefix string) (map[string][]byte, error) {
	result := make(map[string][]byte)

	depth := strings.Count(prefix, "/") + 1
	if depth < 3 || !strings.HasPrefix(prefix, "smart/") {
		return result, nil
	}
	rest := prefix[6:]
	keyType, rest, _ := strings.Cut(rest, "/")

	singleKey := false
	switch keyType {
	case KeyTypeNode, KeyTypePrefetch, KeyTypeHostFailures:
		singleKey = depth == 5
	case KeyTypeRanking:
		singleKey = depth == 4
	case KeyTypeStats:
		singleKey = depth == 6
	}

	if singleKey {
		if op, ok := globalQueue.get(prefix); ok {
			data := make([]byte, len(op.Data))
			copy(data, op.Data)
			result[prefix] = data
			return result, nil
		}
		if data, err := s.DBViewGetItem(prefix); err == nil {
			result[prefix] = data
		}
		return result, nil
	}

	strict := depth >= 4

	for _, op := range globalQueue.snapshot() {
		key := formatOperationKey(&op)
		if key == "" || !matchKeyPrefix(key, prefix, strict) {
			continue
		}
		data := make([]byte, len(op.Data))
		copy(data, op.Data)
		result[key] = data
	}

	// Smart statistics, rankings and prefetch data are used for selection
	// decisions, so the full deterministic result set is always scanned (no
	// reservoir sampling).
	dbResult, err := s.DBViewPrefixScan(prefix, -1, strict)
	if err != nil {
		return result, nil
	}
	for k, v := range dbResult {
		if _, exists := result[k]; !exists {
			result[k] = v
		}
	}

	return result, nil
}

func (s *Store) DBViewGetItem(key string) ([]byte, error) {
	if db == nil {
		return nil, errors.New("DB Cache file load failed")
	}
	keyBytes := []byte(key)

	var data []byte
	err := db.View(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketSmartStats)
		if bucket == nil {
			return errors.New("bucket not found")
		}

		value := bucket.Get(keyBytes)
		if value == nil {
			return errors.New("item not found")
		}

		data = append(data[:0], value...)
		return nil
	})
	return data, err
}

// 将单个条目保存到数据库
func (s *Store) DBBatchPutItem(key string, value []byte) error {
	if db == nil {
		return errors.New("DB Cache file load failed")
	}
	keyBytes := []byte(key)

	err := db.Batch(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketSmartStats)
		if bucket == nil {
			var err error
			bucket, err = tx.CreateBucketIfNotExists(bucketSmartStats)
			if err != nil {
				return err
			}
		}
		return bucket.Put(keyBytes, value)
	})
	if err == nil {
		invalidateIndexForKey(key)
	}
	return err
}

func parseKeyGroup(key string) (config, group string, hasGroup bool) {
	parts := strings.Split(key, "/")
	if len(parts) < 4 || parts[0] != "smart" {
		return "", "", false
	}
	config = UnescapeKeySegment(parts[2])
	group = UnescapeKeySegment(parts[3])
	return config, group, group != ""
}

func invalidateIndexForKey(key string) {
	config, group, hasGroup := parseKeyGroup(key)
	if hasGroup {
		groupIndex.invalidate(groupKey{config: config, group: group})
	}
}

// 扫描前缀匹配的记录并随机返回结果
func (s *Store) DBViewPrefixScan(prefix string, maxResults int, strict bool) (map[string][]byte, error) {
	if db == nil {
		return nil, errors.New("DB Cache file load failed")
	}

	resultCap := 0
	if maxResults > 0 {
		resultCap = maxResults
	}
	result := make(map[string][]byte, resultCap)

	if maxResults == 0 {
		return result, nil
	}

	type kv struct {
		key string
		val []byte
	}

	var reservoir []kv
	seen := 0

	err := db.View(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketSmartStats)
		if bucket == nil {
			return nil
		}
		cursor := bucket.Cursor()
		prefixBytes := []byte(prefix)

		if maxResults < 0 {
			for k, v := cursor.Seek(prefixBytes); k != nil && bytes.HasPrefix(k, prefixBytes); k, v = cursor.Next() {
				if strict && len(k) > len(prefixBytes) && k[len(prefixBytes)] != '/' {
					continue
				}
				keyCopy := string(k)
				dataCopy := make([]byte, len(v))
				copy(dataCopy, v)
				result[keyCopy] = dataCopy
			}
			return nil
		}

		reservoir = make([]kv, 0, maxResults)
		for k, v := cursor.Seek(prefixBytes); k != nil && bytes.HasPrefix(k, prefixBytes); k, v = cursor.Next() {
			if strict && len(k) > len(prefixBytes) && k[len(prefixBytes)] != '/' {
				continue
			}

			if len(reservoir) < maxResults {
				dataCopy := make([]byte, len(v))
				copy(dataCopy, v)
				reservoir = append(reservoir, kv{key: string(k), val: dataCopy})
				seen++
				continue
			}

			seen++
			j := rand.Intn(seen)
			if j < maxResults {
				dataCopy := make([]byte, len(v))
				copy(dataCopy, v)
				reservoir[j] = kv{key: string(k), val: dataCopy}
			}
		}
		return nil
	})

	if err != nil {
		return nil, err
	}

	for _, item := range reservoir {
		result[item.key] = item.val
	}

	return result, nil
}

// 删除前缀匹配的所有记录
func (s *Store) DBBatchDeletePrefix(prefixes []string, strict bool) error {
	if db == nil {
		return errors.New("DB Cache file load failed")
	}

	err := db.Batch(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(bucketSmartStats)
		if bucket == nil {
			return nil
		}

		cursor := bucket.Cursor()
		for _, prefix := range prefixes {
			prefixBytes := []byte(prefix)
			for k, _ := cursor.Seek(prefixBytes); k != nil && bytes.HasPrefix(k, prefixBytes); {
				if strict && len(k) > len(prefixBytes) && k[len(prefixBytes)] != '/' {
					k, _ = cursor.Next()
					continue
				}
				if err := cursor.Delete(); err != nil {
					return err
				}
				k, _ = cursor.Next()
			}
		}
		return nil
	})
	if err == nil {
		for _, prefix := range prefixes {
			if config, group, hasGroup := parseKeyGroup(prefix); hasGroup {
				groupIndex.invalidate(groupKey{config: config, group: group})
			} else if len(strings.Split(prefix, "/")) >= 3 {
				groupIndex.invalidateMatching("config", UnescapeKeySegment(strings.Split(prefix, "/")[2]), "")
			}
		}
	}
	return err
}
