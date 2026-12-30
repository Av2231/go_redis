package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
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
		if len(args) > 3 { /
			return encodeError("syntax error")
		}
		db.set(args[1], args[2])
		return encodeSimpleString("OK")
	case "GET":
		if len(args) != 2 {
			return encodeError("wrong number of arguments for 'get' command")
		}
		value, ok := db.get(args[1])
		if !ok {
			return nullBulkString
		}
		return encodeBulkString(value)
	default:
		return encodeError(fmt.Sprintf("unknown command %q", args[0]))
	}
}
