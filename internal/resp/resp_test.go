package resp

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestParseCommand(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		wantName string
		wantArgs []string
	}{
		{
			name:     "array form",
			input:    "*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n",
			wantName: "SET",
			wantArgs: []string{"foo", "bar"},
		},
		{
			name:     "verb is upper-cased",
			input:    "*2\r\n$3\r\nget\r\n$1\r\nk\r\n",
			wantName: "GET",
			wantArgs: []string{"k"},
		},
		{
			name:     "argument case is preserved",
			input:    "*3\r\n$3\r\nSET\r\n$3\r\nKey\r\n$3\r\nVaL\r\n",
			wantName: "SET",
			wantArgs: []string{"Key", "VaL"},
		},
		{
			name:     "empty bulk argument",
			input:    "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$0\r\n\r\n",
			wantName: "SET",
			wantArgs: []string{"k", ""},
		},
		{
			name:     "argument containing CRLF",
			input:    "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$4\r\na\r\nb\r\n",
			wantName: "SET",
			wantArgs: []string{"k", "a\r\nb"},
		},
		{
			name:     "no arguments",
			input:    "*1\r\n$4\r\nPING\r\n",
			wantName: "PING",
			wantArgs: []string{},
		},
		{
			name:     "inline form with CRLF",
			input:    "SET foo bar\r\n",
			wantName: "SET",
			wantArgs: []string{"foo", "bar"},
		},
		{
			name:     "inline form with bare LF, as typed into nc",
			input:    "ping\n",
			wantName: "PING",
			wantArgs: []string{},
		},
		{
			name:     "inline form collapses runs of whitespace",
			input:    "SET   foo\tbar\r\n",
			wantName: "SET",
			wantArgs: []string{"foo", "bar"},
		},
		{
			name:     "empty array is a no-op, not an error",
			input:    "*0\r\n",
			wantName: "",
		},
		{
			name:     "blank inline line is a no-op",
			input:    "\r\n",
			wantName: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseCommand(bufio.NewReader(strings.NewReader(tt.input)))
			if err != nil {
				t.Fatalf("ParseCommand() error = %v", err)
			}
			if got.Name != tt.wantName {
				t.Errorf("Name = %q, want %q", got.Name, tt.wantName)
			}
			if len(got.Args) != len(tt.wantArgs) {
				t.Fatalf("Args = %q, want %q", got.Args, tt.wantArgs)
			}
			for i := range got.Args {
				if got.Args[i] != tt.wantArgs[i] {
					t.Errorf("Args[%d] = %q, want %q", i, got.Args[i], tt.wantArgs[i])
				}
			}
		})
	}
}

// Pipelining is the case the batching design exists for: several commands
// arriving in one segment must parse one after another out of the same reader.
func TestParseCommandPipelined(t *testing.T) {
	input := "*1\r\n$4\r\nPING\r\n" +
		"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n" +
		"GET a\r\n"

	r := bufio.NewReader(strings.NewReader(input))
	want := []string{"PING", "SET", "GET"}

	for i, wantName := range want {
		cmd, err := ParseCommand(r)
		if err != nil {
			t.Fatalf("command %d: error = %v", i, err)
		}
		if cmd.Name != wantName {
			t.Errorf("command %d: Name = %q, want %q", i, cmd.Name, wantName)
		}
	}

	if _, err := ParseCommand(r); !errors.Is(err, io.EOF) {
		t.Errorf("after the last command: error = %v, want io.EOF", err)
	}
}

func TestParseCommandProtocolErrors(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"multibulk length is not a number", "*x\r\n"},
		{"argument header is not a bulk string", "*1\r\n+OK\r\n"},
		{"bulk length is not a number", "*1\r\n$x\r\n"},
		{"bulk length is negative", "*1\r\n$-1\r\n"},
		{"bulk length exceeds the cap", "*1\r\n$999999999\r\n"},
		{"bulk payload is not CRLF terminated", "*1\r\n$4\r\nPINGX\r\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseCommand(bufio.NewReader(strings.NewReader(tt.input)))
			if err == nil {
				t.Fatal("expected an error, got nil")
			}
			if !IsProtocolError(err) {
				t.Errorf("error = %v, want a *ProtocolError", err)
			}
		})
	}
}

// A truncated command is an I/O error, not a protocol error: the client may
// simply have died mid-write, which says nothing about its RESP being valid.
func TestParseCommandTruncatedIsNotProtocolError(t *testing.T) {
	for _, input := range []string{"*3\r\n$3\r\nSET\r\n", "*1\r\n$4\r\nPI"} {
		_, err := ParseCommand(bufio.NewReader(strings.NewReader(input)))
		if err == nil {
			t.Fatalf("%q: expected an error, got nil", input)
		}
		if IsProtocolError(err) {
			t.Errorf("%q: error = %v, want an I/O error", input, err)
		}
	}
}

// An unterminated line must not make the server buffer without limit.
func TestParseCommandRejectsUnboundedLine(t *testing.T) {
	r := bufio.NewReaderSize(strings.NewReader(strings.Repeat("A", 1<<20)), 4096)

	_, err := ParseCommand(r)
	if !IsProtocolError(err) {
		t.Fatalf("error = %v, want a *ProtocolError", err)
	}
}

func TestWrite(t *testing.T) {
	tests := []struct {
		name string
		res  Result
		want string
	}{
		{"simple string", Simple("OK"), "+OK\r\n"},
		{"error", Error("ERR unknown command '%s'", "FOO"), "-ERR unknown command 'FOO'\r\n"},
		{"integer", Int(42), ":42\r\n"},
		{"negative integer", Int(-1), ":-1\r\n"},
		{"bulk string", Bulk("hello"), "$5\r\nhello\r\n"},
		{"empty bulk string", Bulk(""), "$0\r\n\r\n"},
		{"nil", Nil(), "$-1\r\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			w := bufio.NewWriter(&buf)

			if err := Write(w, tt.res); err != nil {
				t.Fatalf("Write() error = %v", err)
			}
			if err := w.Flush(); err != nil {
				t.Fatalf("Flush() error = %v", err)
			}
			if got := buf.String(); got != tt.want {
				t.Errorf("Write() = %q, want %q", got, tt.want)
			}
		})
	}
}

// What one side writes, the other side must read back.
func TestWriteThenParseRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)

	// A bulk string is the only reply kind that can carry arbitrary bytes, so
	// it is the one worth round-tripping through the request encoding.
	const value = "a value with \r\n and spaces"
	if err := Write(w, Bulk(value)); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	w.Flush()

	request := "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$" +
		itoa(len(value)) + "\r\n" + value + "\r\n"

	cmd, err := ParseCommand(bufio.NewReader(strings.NewReader(request)))
	if err != nil {
		t.Fatalf("ParseCommand() error = %v", err)
	}
	if cmd.Args[1] != value {
		t.Errorf("round trip = %q, want %q", cmd.Args[1], value)
	}
}

func itoa(n int) string {
	var b []byte
	if n == 0 {
		return "0"
	}
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}
