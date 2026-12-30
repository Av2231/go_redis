package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

func main() {
	l, err := net.Listen("tcp", "0.0.0.0:6379")
	if err != nil {
		fmt.Println("Failed to bind to port 6379")
		os.Exit(1)
	}
	defer l.Close()

	db := newStore()

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("Error accepting connection: ", err.Error())
			continue
		}
		go handleConn(conn, db)
	}
}

func handleConn(conn net.Conn, db *store) {
	defer conn.Close()

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	commands := make(chan []string)
	go readCommands(ctx, cancel, conn, commands)

	for args := range commands {
		if _, err := io.WriteString(conn, handleCommand(ctx, args, db)); err != nil {
			return
		}
	}
	if err := context.Cause(ctx); errors.Is(err, errProtocol) {
		io.WriteString(conn, encodeError(err.Error()))
	}
}

func readCommands(ctx context.Context, cancel context.CancelCauseFunc, conn net.Conn, commands chan<- []string) {
	defer close(commands)

	r := bufio.NewReader(conn)
	for {
		args, err := readCommand(r)
		if err != nil {
			cancel(err)
			return
		}
		if len(args) == 0 {
			continue
		}
		select {
		case commands <- args:
		case <-ctx.Done():
			return
		}
	}
}

func handleCommand(ctx context.Context, args []string, db *store) string {
	switch strings.ToUpper(args[0]) {
	case "PING":
		return encodeSimpleString("PONG")
	case "ECHO":
		if len(args) != 2 {
			return encodeError("wrong number of arguments for 'echo' command")
		}
		return encodeBulkString(args[1])
	case "SET":
		if len(args) < 3 {
			return encodeError("wrong number of arguments for 'set' command")
		}
		ttl, err := parseSetOptions(args[3:])
		if err != nil {
			return encodeError(err.Error())
		}
		db.set(args[1], args[2], ttl)
		return encodeSimpleString("OK")
	case "GET":
		if len(args) != 2 {
			return encodeError("wrong number of arguments for 'get' command")
		}
		value, ok, err := db.get(args[1])
		if err != nil {
			return encodeStoreError(err)
		}
		if !ok {
			return nullBulkString
		}
		return encodeBulkString(value)
	case "TYPE":
		if len(args) != 2 {
			return encodeError("wrong number of arguments for 'type' command")
		}
		return encodeSimpleString(string(db.typeOf(args[1])))
	case "RPUSH":
		if len(args) < 3 {
			return encodeError("wrong number of arguments for 'rpush' command")
		}
		n, err := db.rpush(args[1], args[2:]...)
		if err != nil {
			return encodeStoreError(err)
		}
		return encodeInteger(n)
	case "LPUSH":
		if len(args) < 3 {
			return encodeError("wrong number of arguments for 'lpush' command")
		}
		n, err := db.lpush(args[1], args[2:]...)
		if err != nil {
			return encodeStoreError(err)
		}
		return encodeInteger(n)
	case "LPOP":
		if len(args) != 2 && len(args) != 3 {
			return encodeError("wrong number of arguments for 'lpop' command")
		}
		count, hasCount := 1, len(args) == 3
		if hasCount {
			n, err := strconv.Atoi(args[2])
			if err != nil || n < 0 {
				return encodeError("value is out of range, must be positive")
			}
			count = n
		}
		items, ok, err := db.lpop(args[1], count)
		if err != nil {
			return encodeStoreError(err)
		}
		if !ok {
			if hasCount {
				return nullArray
			}
			return nullBulkString
		}
		if hasCount {
			return encodeArray(items)
		}
		return encodeBulkString(items[0])
	case "BLPOP":
		if len(args) != 3 {
			return encodeError("wrong number of arguments for 'blpop' command")
		}
		timeout, err := parseBlockTimeout(args[2])
		if err != nil {
			return encodeError(err.Error())
		}
		if timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
		value, ok, err := db.blpop(ctx, args[1])
		if err != nil {
			return encodeStoreError(err)
		}
		if !ok {
			return nullArray
		}
		return encodeArray([]string{args[1], value})
	case "LLEN":
		if len(args) != 2 {
			return encodeError("wrong number of arguments for 'llen' command")
		}
		n, err := db.llen(args[1])
		if err != nil {
			return encodeStoreError(err)
		}
		return encodeInteger(n)
	case "LRANGE":
		if len(args) != 4 {
			return encodeError("wrong number of arguments for 'lrange' command")
		}
		start, err := strconv.Atoi(args[2])
		if err != nil {
			return encodeError("value is not an integer or out of range")
		}
		stop, err := strconv.Atoi(args[3])
		if err != nil {
			return encodeError("value is not an integer or out of range")
		}
		items, err := db.lrange(args[1], start, stop)
		if err != nil {
			return encodeStoreError(err)
		}
		return encodeArray(items)
	case "XADD":
		if len(args) < 5 || len(args)%2 == 0 {
			return encodeError("wrong number of arguments for 'xadd' command")
		}
		spec, err := parseStreamIDSpec(args[2])
		if err != nil {
			return encodeStoreError(err)
		}
		id, err := db.xadd(args[1], spec, args[3:])
		if err != nil {
			return encodeStoreError(err)
		}
		return encodeBulkString(id.String())
	case "XRANGE":
		if len(args) != 4 {
			return encodeError("wrong number of arguments for 'xrange' command")
		}
		start, err := parseRangeID(args[2], 0)
		if err != nil {
			return encodeStoreError(err)
		}
		end, err := parseRangeID(args[3], math.MaxUint64)
		if err != nil {
			return encodeStoreError(err)
		}
		entries, err := db.xrange(args[1], start, end)
		if err != nil {
			return encodeStoreError(err)
		}
		return encodeStreamEntries(entries)
	case "XREAD":
		if len(args) < 4 {
			return encodeError("wrong number of arguments for 'xread' command")
		}
		if !strings.EqualFold(args[1], "STREAMS") {
			return encodeError("syntax error")
		}
		streams := args[2:]
		if len(streams)%2 != 0 {
			return encodeError("Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified.")
		}
		keys, ids := streams[:len(streams)/2], streams[len(streams)/2:]
		after := make([]streamID, len(ids))
		for i, s := range ids {
			id, err := parseStreamID(s, 0)
			if err != nil {
				return encodeStoreError(err)
			}
			after[i] = id
		}
		results, err := db.xread(keys, after)
		if err != nil {
			return encodeStoreError(err)
		}
		if len(results) == 0 {
			return nullArray
		}
		return encodeStreamResults(results)
	default:
		return encodeError(fmt.Sprintf("unknown command %q", args[0]))
	}
}

func parseSetOptions(opts []string) (time.Duration, error) {
	if len(opts) == 0 {
		return 0, nil
	}
	if len(opts) != 2 {
		return 0, errors.New("syntax error")
	}

	var unit time.Duration
	switch strings.ToUpper(opts[0]) {
	case "EX":
		unit = time.Second
	case "PX":
		unit = time.Millisecond
	default:
		return 0, errors.New("syntax error")
	}

	n, err := strconv.ParseInt(opts[1], 10, 64)
	if err != nil {
		return 0, errors.New("value is not an integer or out of range")
	}
	if n <= 0 || n > math.MaxInt64/int64(unit) {
		return 0, errors.New("invalid expire time in 'set' command")
	}
	return time.Duration(n) * unit, nil
}

func parseBlockTimeout(s string) (time.Duration, error) {
	seconds, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(seconds) {
		return 0, errors.New("timeout is not a float or out of range")
	}
	if seconds < 0 {
		return 0, errors.New("timeout is negative")
	}
	if seconds >= math.MaxInt64/float64(time.Second) {
		return 0, errors.New("timeout is out of range")
	}
	return time.Duration(math.Ceil(seconds * float64(time.Second))), nil
}
