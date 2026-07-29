package resp

import (
	"bufio"
	"errors"
	"io"
	"strconv"
	"strings"
)

const (
	// maxArrayLen caps how many arguments one command may have.
	maxArrayLen = 1024 * 1024

	// maxBulkLen caps a single argument. It exists so that a client cannot make
	// the server allocate arbitrary memory by announcing a huge bulk string it
	// never intends to send. Redis's equivalent (proto-max-bulk-len) defaults to
	// 512MB; 8MiB is plenty for a cache of small values and keeps a hostile
	// header cheap.
	maxBulkLen = 8 << 20
)

// ParseCommand reads one command from r, blocking until enough bytes arrive.
//
// It returns:
//   - io.EOF when the client closed the connection cleanly between commands,
//   - a *ProtocolError when the bytes are not valid RESP (fatal, unrecoverable),
//   - any other error for I/O failures, including the deadline the server sets
//     to unblock this goroutine during teardown.
func ParseCommand(r *bufio.Reader) (Command, error) {
	prefix, err := r.Peek(1)
	if err != nil {
		return Command{}, err
	}

	// Real clients send arrays. A bare line is an inline command, which Redis
	// supports so a human with telnet or nc can talk to the server; we keep it
	// for the same reason.
	if prefix[0] == '*' {
		return parseArray(r)
	}
	return parseInline(r)
}

// parseArray handles the normal client encoding: *N\r\n followed by N bulk
// strings.
func parseArray(r *bufio.Reader) (Command, error) {
	header, err := readLine(r)
	if err != nil {
		return Command{}, err
	}

	n, err := strconv.Atoi(header[1:])
	if err != nil || n > maxArrayLen {
		return Command{}, protoErr("invalid multibulk length")
	}
	if n <= 0 {
		// *0 and *-1 are well-formed and carry no work. Redis ignores them
		// silently rather than erroring, and so do we.
		return Command{}, nil
	}

	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		header, err := readLine(r)
		if err != nil {
			return Command{}, err
		}
		if len(header) == 0 || header[0] != '$' {
			return Command{}, protoErr("expected '$', got %q", header)
		}

		length, err := strconv.Atoi(header[1:])
		if err != nil || length < 0 || length > maxBulkLen {
			return Command{}, protoErr("invalid bulk length")
		}

		// Read the payload and its trailing CRLF in one call: the length is
		// known, so there is nothing to scan for.
		buf := make([]byte, length+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return Command{}, err
		}
		if buf[length] != '\r' || buf[length+1] != '\n' {
			return Command{}, protoErr("bulk string is not CRLF terminated")
		}

		args = append(args, string(buf[:length]))
	}

	return Command{Name: strings.ToUpper(args[0]), Args: args[1:]}, nil
}

// parseInline handles a plain whitespace-separated line, for debugging by hand.
// It does not implement quoting, so an inline argument cannot contain a space —
// a limitation the array form does not have, and the reason real clients use
// the array form.
func parseInline(r *bufio.Reader) (Command, error) {
	line, err := readLine(r)
	if err != nil {
		return Command{}, err
	}

	fields := strings.Fields(line)
	if len(fields) == 0 {
		return Command{}, nil // blank line: nothing to do
	}
	return Command{Name: strings.ToUpper(fields[0]), Args: fields[1:]}, nil
}

// readLine reads up to the next \n and returns the line without its terminator.
//
// It accepts a bare \n as well as \r\n: real clients always send \r\n, but a
// human typing into nc sends only \n, and rejecting that would make the inline
// form useless for the one job it has.
//
// ReadSlice rather than ReadString is deliberate. ReadSlice is bounded by the
// reader's buffer, so a client that opens a connection and streams megabytes
// without ever sending a newline gets a protocol error instead of making the
// server allocate without limit.
func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return "", protoErr("too big inline request")
		}
		return "", err
	}

	line = line[:len(line)-1] // drop '\n'
	if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}
	return string(line), nil
}
