package main

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

var (
	errInvalidStreamID  = errors.New("Invalid stream ID specified as stream command argument")
	errStreamIDZero     = errors.New("The ID specified in XADD must be greater than 0-0")
	errStreamIDTooSmall = errors.New("The ID specified in XADD is equal or smaller than the target stream top item")
)

type streamID struct {
	ms  uint64
	seq uint64
}

type streamEntry struct {
	id     streamID
	fields []string
}

type streamResult struct {
	key     string
	entries []streamEntry
}

type streamIDSpec struct {
	id      streamID
	autoMs  bool
	autoSeq bool
}

func parseStreamIDSpec(s string) (streamIDSpec, error) {
	if s == "*" {
		return streamIDSpec{autoMs: true, autoSeq: true}, nil
	}
	if msPart, ok := strings.CutSuffix(s, "-*"); ok {
		ms, err := strconv.ParseUint(msPart, 10, 64)
		if err != nil {
			return streamIDSpec{}, errInvalidStreamID
		}
		return streamIDSpec{id: streamID{ms: ms}, autoSeq: true}, nil
	}
	id, err := parseStreamID(s, 0)
	return streamIDSpec{id: id}, err
}

func (spec streamIDSpec) next(last streamID) (streamID, error) {
	id := spec.id
	if spec.autoMs {
		id.ms = max(uint64(time.Now().UnixMilli()), last.ms)
	}
	if spec.autoSeq && id.ms == last.ms {
		if last.seq == math.MaxUint64 {
			return streamID{}, errStreamIDTooSmall
		}
		id.seq = last.seq + 1
	}
	if id.compare(last) <= 0 {
		return streamID{}, errStreamIDTooSmall
	}
	return id, nil
}

func parseRangeID(s string, defaultSeq uint64) (streamID, error) {
	switch s {
	case "-":
		return streamID{}, nil
	case "+":
		return streamID{ms: math.MaxUint64, seq: math.MaxUint64}, nil
	default:
		return parseStreamID(s, defaultSeq)
	}
}

func parseStreamID(s string, defaultSeq uint64) (streamID, error) {
	msPart, seqPart, hasSeq := strings.Cut(s, "-")
	ms, err := strconv.ParseUint(msPart, 10, 64)
	if err != nil {
		return streamID{}, errInvalidStreamID
	}
	if !hasSeq {
		return streamID{ms: ms, seq: defaultSeq}, nil
	}
	seq, err := strconv.ParseUint(seqPart, 10, 64)
	if err != nil {
		return streamID{}, errInvalidStreamID
	}
	return streamID{ms: ms, seq: seq}, nil
}

func (id streamID) compare(other streamID) int {
	return cmp.Or(cmp.Compare(id.ms, other.ms), cmp.Compare(id.seq, other.seq))
}

func (id streamID) String() string {
	return fmt.Sprintf("%d-%d", id.ms, id.seq)
}

type streamPosition struct {
	id     streamID
	latest bool
}

type xreadOptions struct {
	keys    []string
	from    []streamPosition
	block   bool
	timeout time.Duration
}

func parseXReadOptions(args []string) (xreadOptions, error) {
	var opts xreadOptions
	if len(args) >= 2 && strings.EqualFold(args[0], "BLOCK") {
		ms, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil || ms > math.MaxInt64/int64(time.Millisecond) {
			return opts, errors.New("timeout is not an integer or out of range")
		}
		if ms < 0 {
			return opts, errors.New("timeout is negative")
		}
		opts.block = true
		opts.timeout = time.Duration(ms) * time.Millisecond
		args = args[2:]
	}
	if len(args) < 2 || !strings.EqualFold(args[0], "STREAMS") {
		return opts, errors.New("syntax error")
	}

	streams := args[1:]
	if len(streams)%2 != 0 {
		return opts, errors.New("Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified.")
	}
	opts.keys = streams[:len(streams)/2]
	for _, s := range streams[len(streams)/2:] {
		if s == "$" {
			opts.from = append(opts.from, streamPosition{latest: true})
			continue
		}
		id, err := parseStreamID(s, 0)
		if err != nil {
			return opts, err
		}
		opts.from = append(opts.from, streamPosition{id: id})
	}
	return opts, nil
}
