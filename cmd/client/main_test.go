package main

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"strings"
	"testing"
	"testing/synctest"

	"tcp-chat/internal/protocol"
)

func TestMenuPrintsCompleteReplyBeforeContinue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, server := net.Pipe()
		defer server.Close()
		input, keyboard := io.Pipe()
		defer input.Close()
		defer keyboard.Close()
		var output bytes.Buffer
		exit := make(chan error, 1)
		go func() {
			defer client.Close()
			exit <- runClient(client, input, &output)
		}()
		reader := bufio.NewReader(server)
		typeInput := func(text string) {
			t.Helper()
			if _, err := io.WriteString(keyboard, text); err != nil {
				t.Fatal(err)
			}
		}
		wantRequest := func(want string) {
			t.Helper()
			got, err := reader.ReadString('\n')
			if err != nil || got != want+"\n" {
				t.Fatalf("request = %q, %v; want %q", got, err, want)
			}
		}
		send := func(data []byte) {
			t.Helper()
			if _, err := server.Write(data); err != nil {
				t.Fatal(err)
			}
		}

		typeInput("Alice\n")
		wantRequest(protocol.FramedLoginPrefix + "Alice")
		send(protocol.Encode(protocol.Reply, "用户名设置成功"))

		for _, tc := range []struct {
			input, request, reply string
		}{
			{"3\n/history\n", "/history", "历史消息 #8 最新消息\n历史消息 #7 次新消息"},
			{"3\n/history 7\n", "/history 7", "历史消息 #6 较早消息\n历史消息 #5 更早消息"},
			{"3\n/history 1\n", "/history 1", "没有更多历史消息"},
			{"3\n/history x\n", "/history x", "消息ID必须是有效的整数。"},
			{"3\n普通公聊\n", "普通公聊", ""},
			{"1\n", "who", "在线用户:\n1.Alice"},
		} {
			typeInput(tc.input)
			wantRequest(tc.request)
			synctest.Wait()
			before := output.String()
			if !strings.HasSuffix(before, "请输入公聊消息:\n") && !strings.HasSuffix(before, "请选择操作:\n") {
				t.Fatalf("printed output too early for %q: %s", tc.request, before)
			}

			// TCP 可能将同一条回复拆成多次读取。
			data := protocol.Encode(protocol.Reply, tc.reply)
			end := len(data) - 2
			send(data[:end])
			synctest.Wait()
			if output.String() != before {
				t.Fatalf("printed before %q finished: %s", tc.request, output.String())
			}
			send(data[end:])
			synctest.Wait()
			want := "请输入回车键继续\n"
			if tc.reply != "" {
				want = tc.reply + "\n" + want
			}
			if got := strings.TrimPrefix(output.String(), before); got != want {
				t.Fatalf("output for %q = %q; want %q", tc.request, got, want)
			}

			push := "Bob: 等待回车期间收到的消息"
			send(protocol.Encode(protocol.Push, push))
			synctest.Wait()
			if output.String() != before+want {
				t.Fatalf("printed a push while waiting for Enter: %s", output.String())
			}
			typeInput("\n")
			synctest.Wait()
			if got := strings.TrimPrefix(output.String(), before+want); !strings.HasPrefix(got, push+"\n\n------菜单-------\n") {
				t.Fatalf("push was not shown before the next menu: %q", got)
			}
		}
		typeInput("0\n")
		if err := <-exit; err != nil {
			t.Fatal(err)
		}
	})
}
