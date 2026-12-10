package main

import (
	"bufio"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"tcp-chat/internal/protocol"
)

func TestConnectionRepliesAndLegacyBroadcast(t *testing.T) {
	db := sql.OpenDB(historyTestDB{})
	defer db.Close()
	um := newUserManager()
	connect := func() net.Conn {
		client, server := net.Pipe()
		t.Cleanup(func() { client.Close() })
		client.SetDeadline(time.Now().Add(5 * time.Second))
		go handleConnection(server, um, db)
		return client
	}
	send := func(conn net.Conn, text string) {
		t.Helper()
		if _, err := fmt.Fprintln(conn, text); err != nil {
			t.Fatal(err)
		}
	}

	client := connect()
	decoder := json.NewDecoder(client)
	wantFrame := func(kind, text string) {
		t.Helper()
		var frame protocol.Frame
		if err := decoder.Decode(&frame); err != nil {
			t.Fatal(err)
		}
		if frame.Kind != kind || frame.Text != text {
			t.Fatalf("frame = %+v; want kind %q, text %q", frame, kind, text)
		}
	}
	send(client, protocol.FramedLoginPrefix+"Alice")
	wantFrame(protocol.Reply, "用户名设置成功")
	for _, tc := range []struct{ request, reply string }{
		{"/history", "历史消息 #8 最新\n历史消息 #7 次新"},
		{"/history 7", "历史消息 #6 较早\n历史消息 #5 更早"},
		{"/history 1", "没有更多历史消息"},
		{"/history x", "消息ID必须是有效的整数。"},
		{"/history 2", "查询历史消息失败：test query failed"},
	} {
		send(client, tc.request)
		wantFrame(protocol.Reply, tc.reply)
	}

	legacy := connect()
	reader := bufio.NewReader(legacy)
	wantLegacy := func(want string) {
		t.Helper()
		got, err := reader.ReadString('\n')
		if err != nil || got != want+"\n" {
			t.Fatalf("legacy line = %q, %v; want %q", got, err, want)
		}
	}
	send(legacy, "Bob")
	wantFrame(protocol.Push, "Bob: 上线了")
	send(legacy, "who")
	for _, line := range []string{"WHO_BEGIN", "1.Alice", "2.Bob", "WHO_END"} {
		wantLegacy(line)
	}
	send(client, "to|Bob|你好")
	wantFrame(protocol.Reply, "已发送给 Bob: 你好")
	wantLegacy("Alice: 你好")

	const broadcast = "hello [user=00001,sequence=1,t=123]"
	send(client, broadcast)
	wantFrame(protocol.Reply, "")
	wantLegacy("Alice: " + broadcast)
}

type historyTestDB struct{ driver.Connector }

func (historyTestDB) Connect(context.Context) (driver.Conn, error) { return historyTestConn{}, nil }

type historyTestConn struct{ driver.Conn }

func (historyTestConn) Close() error { return nil }

func (historyTestConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return historyTestResult{}, nil
}

type historyTestResult struct{}

func (historyTestResult) LastInsertId() (int64, error) { return 9, nil }
func (historyTestResult) RowsAffected() (int64, error) { return 1, nil }

func (historyTestConn) QueryContext(_ context.Context, _ string, args []driver.NamedValue) (driver.Rows, error) {
	if len(args) == 0 || args[0].Value != "Alice" {
		return nil, fmt.Errorf("unexpected history query arguments: %v", args)
	}
	if len(args) == 1 {
		return &historyTestRows{{int64(8), "最新"}, {int64(7), "次新"}}, nil
	}
	switch args[1].Value {
	case int64(7):
		return &historyTestRows{{int64(6), "较早"}, {int64(5), "更早"}}, nil
	case int64(1):
		return &historyTestRows{}, nil
	case int64(2):
		return nil, errors.New("test query failed")
	default:
		return nil, fmt.Errorf("unexpected history cursor: %v", args[1].Value)
	}
}

type historyTestRows [][2]driver.Value

func (*historyTestRows) Columns() []string { return []string{"id", "content"} }
func (*historyTestRows) Close() error      { return nil }
func (r *historyTestRows) Next(dest []driver.Value) error {
	if len(*r) == 0 {
		return io.EOF
	}
	copy(dest, (*r)[0][:])
	*r = (*r)[1:]
	return nil
}
