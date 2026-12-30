package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const (
	maxArrayLen = 1024 * 1024
	maxBulkLen  = 512 * 1024 * 1024
)

var errProtocol = errors.New("Protocol error")

const nullBulkString = "$-1\r\n"

const nullArray = "*-1\r\n"

func readCommand(r *bufio.Reader) ([]string, error) {
	n, err := readLength(r, '*', maxArrayLen)
	if err != nil {
		return nil, err
	}

	var args []string
	for i := 0; i < n; i++ {
		arg, err := readBulkString(r)
		if err != nil {
			return nil, err
		}
		args = append(args, arg)
	}
	return args, nil
}

func readBulkString(r *bufio.Reader) (string, error) {
	n, err := readLength(r, '$', maxBulkLen)
	if err != nil {
		return "", err
	}

	buf := make([]byte, n+2)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	if string(buf[n:]) != "\r\n" {
		return "", fmt.Errorf("%w: bulk string not terminated by CRLF", errProtocol)
	}
	return string(buf[:n]), nil
}

func readLength(r *bufio.Reader, prefix byte, max int) (int, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return 0, err
	}
	if line[0] != prefix || !strings.HasSuffix(line, "\r\n") {
		return 0, fmt.Errorf("%w: expected '%c'", errProtocol, prefix)
	}
	n, err := strconv.Atoi(line[1 : len(line)-2])
	if err != nil || n < 0 || n > max {
		return 0, fmt.Errorf("%w: invalid length", errProtocol)
	}
	return n, nil
}

func encodeSimpleString(s string) string {
	return "+" + s + "\r\n"
}

func encodeBulkString(s string) string {
	return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s)
}

func encodeError(msg string) string {
	return "-ERR " + msg + "\r\n"
}

func encodeStoreError(err error) string {
	if errors.Is(err, errWrongType) {
		return "-WRONGTYPE " + err.Error() + "\r\n"
	}
	return encodeError(err.Error())
}

func encodeInteger(n int) string {
	return fmt.Sprintf(":%d\r\n", n)
}

func encodeArray(items []string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(items))
	for _, item := range items {
		b.WriteString(encodeBulkString(item))
	}
	return b.String()
}

func encodeStreamEntries(entries []streamEntry) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(entries))
	for _, e := range entries {
		b.WriteString("*2\r\n")
		b.WriteString(encodeBulkString(e.id.String()))
		b.WriteString(encodeArray(e.fields))
	}
	return b.String()
}

func encodeStreamResults(results []streamResult) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(results))
	for _, r := range results {
		b.WriteString("*2\r\n")
		b.WriteString(encodeBulkString(r.key))
		b.WriteString(encodeStreamEntries(r.entries))
	}
	return b.String()
}
