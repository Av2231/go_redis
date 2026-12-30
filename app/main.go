package main

import (
	"bufio"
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

	r := bufio.NewReader(conn)
	for {
		args, err := readCommand(r)
		if err != nil {
			if errors.Is(err, errProtocol) {
				io.WriteString(conn, encodeError(err.Error()))
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		if _, err := io.WriteString(conn, handleCommand(args, db)); err != nil {
			return
		}
	}
}

func handleCommand(args []string, db *store) string {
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
			return encodeWrongType(err)
		}
		if !ok {
			return nullBulkString
		}
		return encodeBulkString(value)
	case "RPUSH":
		if len(args) < 3 {
			return encodeError("wrong number of arguments for 'rpush' command")
		}
		n, err := db.rpush(args[1], args[2:]...)
		if err != nil {
			return encodeWrongType(err)
		}
		return encodeInteger(n)
	case "LPUSH":
		if len(args) < 3 {
			return encodeError("wrong number of arguments for 'lpush' command")
		}
		n, err := db.lpush(args[1], args[2:]...)
		if err != nil {
			return encodeWrongType(err)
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
			return encodeWrongType(err)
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
	case "LLEN":
		if len(args) != 2 {
			return encodeError("wrong number of arguments for 'llen' command")
		}
		n, err := db.llen(args[1])
		if err != nil {
			return encodeWrongType(err)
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
			return encodeWrongType(err)
		}
		return encodeArray(items)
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
