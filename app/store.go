package main

import (
	"errors"
	"slices"
	"sync"
	"time"
)

var errWrongType = errors.New("Operation against a key holding the wrong kind of value")

type entry struct {
	value     string
	list      []string
	expiresAt time.Time
}

func (e entry) isList() bool {
	return e.list != nil
}

func (e entry) expired() bool {
	return !e.expiresAt.IsZero() && !time.Now().Before(e.expiresAt)
}

type store struct {
	mu   sync.Mutex
	data map[string]entry
}

func newStore() *store {
	return &store{data: make(map[string]entry)}
}

func (s *store) set(key, value string, ttl time.Duration) {
	e := entry{value: value}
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
	if e.isList() {
		return "", false, errWrongType
	}
	return e.value, true, nil
}

func (s *store) rpush(key string, values ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	if ok && !e.isList() {
		return 0, errWrongType
	}
	e.list = append(e.list, values...)
	s.data[key] = e
	return len(e.list), nil
}

func (s *store) lpush(key string, values ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	if ok && !e.isList() {
		return 0, errWrongType
	}
	items := slices.Clone(values)
	slices.Reverse(items)
	e.list = append(items, e.list...)
	s.data[key] = e
	return len(e.list), nil
}

func (s *store) lpop(key string, count int) ([]string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	if !ok {
		return nil, false, nil
	}
	if !e.isList() {
		return nil, false, errWrongType
	}

	count = min(count, len(e.list))
	popped := slices.Clone(e.list[:count])
	if count == len(e.list) {
		delete(s.data, key)
		return popped, true, nil
	}
	clear(e.list[:count])
	e.list = e.list[count:]
	s.data[key] = e
	return popped, true, nil
}

func (s *store) llen(key string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	if ok && !e.isList() {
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
	if !e.isList() {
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
