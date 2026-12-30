package main

import (
	"context"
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
	mu      sync.Mutex
	data    map[string]entry
	waiters map[string][]chan string
}

func newStore() *store {
	return &store{
		data:    make(map[string]entry),
		waiters: make(map[string][]chan string),
	}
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

func (s *store) typeOf(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.lookup(key)
	switch {
	case !ok:
		return "none"
	case e.isList():
		return "list"
	default:
		return "string"
	}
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
	s.serveWaiters(key)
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
	if !e.isList() {
		return nil, false, errWrongType
	}

	return s.popFront(key, e, count), true, nil
}

func (s *store) blpop(ctx context.Context, key string) (string, bool, error) {
	s.mu.Lock()
	e, ok := s.lookup(key)
	if ok {
		defer s.mu.Unlock()
		if !e.isList() {
			return "", false, errWrongType
		}
		return s.popFront(key, e, 1)[0], true, nil
	}
	w := make(chan string, 1)
	s.waiters[key] = append(s.waiters[key], w)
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
		s.removeWaiter(key, w)
		return "", false, nil
	}
}

func (s *store) serveWaiters(key string) {
	for len(s.waiters[key]) > 0 {
		e, ok := s.lookup(key)
		if !ok {
			return
		}
		w := s.waiters[key][0]
		s.removeWaiter(key, w)
		w <- s.popFront(key, e, 1)[0]
	}
}

func (s *store) removeWaiter(key string, w chan string) {
	waiters := s.waiters[key]
	if i := slices.Index(waiters, w); i >= 0 {
		waiters = slices.Delete(waiters, i, i+1)
	}
	if len(waiters) == 0 {
		delete(s.waiters, key)
		return
	}
	s.waiters[key] = waiters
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
