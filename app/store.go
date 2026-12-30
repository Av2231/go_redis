package main

import (
	"context"
	"errors"
	"slices"
	"sort"
	"sync"
	"time"
)

var errWrongType = errors.New("Operation against a key holding the wrong kind of value")

type kind string

const (
	kindNone   kind = "none"
	kindString kind = "string"
	kindList   kind = "list"
	kindStream kind = "stream"
)

type entry struct {
	kind      kind
	value     string
	list      []string
	stream    []streamEntry
	expiresAt time.Time
}

func (e entry) expired() bool {
	return !e.expiresAt.IsZero() && !time.Now().Before(e.expiresAt)
}

func (e entry) lastStreamID() streamID {
	if len(e.stream) == 0 {
		return streamID{}
	}
	return e.stream[len(e.stream)-1].id
}

type store struct {
	mu            sync.Mutex
	data          map[string]entry
	listWaiters   map[string][]chan string
	streamWaiters map[string][]chan struct{}
}

func newStore() *store {
	return &store{
		data:          make(map[string]entry),
		listWaiters:   make(map[string][]chan string),
		streamWaiters: make(map[string][]chan struct{}),
	}
}

func (s *store) set(key, value string, ttl time.Duration) {
	e := entry{kind: kindString, value: value}
	if ttl > 0 {
		e.expiresAt = time.Now().Add(ttl)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = e
}

func (s *store) get(key string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	if !ok {
		return "", false, nil
	}
	if e.kind != kindString {
		return "", false, errWrongType
	}
	return e.value, true, nil
}

func (s *store) typeOf(key string) kind {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	if !ok {
		return kindNone
	}
	return e.kind
}

func (s *store) rpush(key string, values ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	if ok && e.kind != kindList {
		return 0, errWrongType
	}
	e.kind = kindList
	e.list = append(e.list, values...)
	s.data[key] = e
	s.serveWaiters(key)
	return len(e.list), nil
}

func (s *store) lpush(key string, values ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	if ok && e.kind != kindList {
		return 0, errWrongType
	}
	items := slices.Clone(values)
	slices.Reverse(items)
	e.kind = kindList
	e.list = append(items, e.list...)
	s.data[key] = e
	s.serveWaiters(key)
	return len(e.list), nil
}

func (s *store) lpop(key string, count int) ([]string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	if !ok {
		return nil, false, nil
	}
	if e.kind != kindList {
		return nil, false, errWrongType
	}

	return s.popFront(key, e, count), true, nil
}

func (s *store) blpop(ctx context.Context, key string) (string, bool, error) {
	s.mu.Lock()
	e, ok := s.lookup(key)
	if ok {
		defer s.mu.Unlock()
		if e.kind != kindList {
			return "", false, errWrongType
		}
		return s.popFront(key, e, 1)[0], true, nil
	}
	w := make(chan string, 1)
	s.listWaiters[key] = append(s.listWaiters[key], w)
	s.mu.Unlock()

	select {
	case value := <-w:
		return value, true, nil
	case <-ctx.Done():
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case value := <-w:
		return value, true, nil
	default:
		removeWaiter(s.listWaiters, key, w)
		return "", false, nil
	}
}

func (s *store) serveWaiters(key string) {
	for len(s.listWaiters[key]) > 0 {
		e, ok := s.lookup(key)
		if !ok {
			return
		}
		w := s.listWaiters[key][0]
		removeWaiter(s.listWaiters, key, w)
		w <- s.popFront(key, e, 1)[0]
	}
}

func removeWaiter[T any](waiters map[string][]chan T, key string, w chan T) {
	remaining := waiters[key]
	if i := slices.Index(remaining, w); i >= 0 {
		remaining = slices.Delete(remaining, i, i+1)
	}
	if len(remaining) == 0 {
		delete(waiters, key)
		return
	}
	waiters[key] = remaining
}

func (s *store) popFront(key string, e entry, count int) []string {
	count = min(count, len(e.list))
	popped := slices.Clone(e.list[:count])
	if count == len(e.list) {
		delete(s.data, key)
		return popped
	}
	clear(e.list[:count])
	e.list = e.list[count:]
	s.data[key] = e
	return popped
}

func (s *store) llen(key string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	if ok && e.kind != kindList {
		return 0, errWrongType
	}
	return len(e.list), nil
}

func (s *store) lrange(key string, start, stop int) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	if !ok {
		return nil, nil
	}
	if e.kind != kindList {
		return nil, errWrongType
	}

	n := len(e.list)
	if start < 0 {
		start = max(start+n, 0)
	}
	if stop < 0 {
		stop += n
	}
	stop = min(stop, n-1)
	if start > stop {
		return nil, nil
	}
	return slices.Clone(e.list[start : stop+1]), nil
}

func (s *store) xadd(key string, spec streamIDSpec, fields []string) (streamID, error) {
	if spec == (streamIDSpec{}) {
		return streamID{}, errStreamIDZero
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	if ok && e.kind != kindStream {
		return streamID{}, errWrongType
	}
	id, err := spec.next(e.lastStreamID())
	if err != nil {
		return streamID{}, err
	}
	e.kind = kindStream
	e.stream = append(e.stream, streamEntry{id: id, fields: fields})
	s.data[key] = e
	for _, w := range s.streamWaiters[key] {
		select {
		case w <- struct{}{}:
		default:
		}
	}
	return id, nil
}

func (s *store) xrange(key string, start, end streamID) ([]streamEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	if !ok {
		return nil, nil
	}
	if e.kind != kindStream {
		return nil, errWrongType
	}

	from := sort.Search(len(e.stream), func(i int) bool {
		return e.stream[i].id.compare(start) >= 0
	})
	to := sort.Search(len(e.stream), func(i int) bool {
		return e.stream[i].id.compare(end) > 0
	})
	if from >= to {
		return nil, nil
	}
	return slices.Clone(e.stream[from:to]), nil
}

func (s *store) xread(keys []string, from []streamPosition) ([]streamResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readStreams(keys, s.resolvePositions(keys, from))
}

func (s *store) xreadBlock(ctx context.Context, keys []string, from []streamPosition) ([]streamResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	after := s.resolvePositions(keys, from)
	for {
		results, err := s.readStreams(keys, after)
		if err != nil || len(results) > 0 || ctx.Err() != nil {
			return results, err
		}
		s.waitForEntries(ctx, keys)
	}
}

func (s *store) resolvePositions(keys []string, from []streamPosition) []streamID {
	after := make([]streamID, len(keys))
	for i, key := range keys {
		after[i] = from[i].id
		if from[i].latest {
			e, _ := s.lookup(key)
			after[i] = e.lastStreamID()
		}
	}
	return after
}

func (s *store) waitForEntries(ctx context.Context, keys []string) {
	w := make(chan struct{}, 1)
	for _, key := range keys {
		s.streamWaiters[key] = append(s.streamWaiters[key], w)
	}

	s.mu.Unlock()
	select {
	case <-w:
	case <-ctx.Done():
	}
	s.mu.Lock()

	for _, key := range keys {
		removeWaiter(s.streamWaiters, key, w)
	}
}

func (s *store) readStreams(keys []string, after []streamID) ([]streamResult, error) {
	var results []streamResult
	for i, key := range keys {
		e, ok := s.lookup(key)
		if !ok {
			continue
		}
		if e.kind != kindStream {
			return nil, errWrongType
		}
		from := sort.Search(len(e.stream), func(j int) bool {
			return e.stream[j].id.compare(after[i]) > 0
		})
		if from < len(e.stream) {
			results = append(results, streamResult{key: key, entries: slices.Clone(e.stream[from:])})
		}
	}
	return results, nil
}

func (s *store) lookup(key string) (entry, bool) {
	e, ok := s.data[key]
	if !ok {
		return entry{}, false
	}
	if e.expired() {
		delete(s.data, key)
		return entry{}, false
	}
	return e, true
}
