package main

import (
	"cmp"
	"errors"
	"fmt"
	"strconv"
	"strings"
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

func parseStreamID(s string) (streamID, error) {
	msPart, seqPart, hasSeq := strings.Cut(s, "-")
	ms, err := strconv.ParseUint(msPart, 10, 64)
	if err != nil {
		return streamID{}, errInvalidStreamID
	}
	if !hasSeq {
		return streamID{ms: ms}, nil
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
