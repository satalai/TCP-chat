package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"

	"tcp-chat/internal/protocol"
)

const (
	continuePrompt = "请输入回车键继续"
	requestTimeout = 10 * time.Second
	menu           = `
------菜单-------
1.查询在线用户
2.私聊模式
3.公聊模式
0.退出
请选择操作:`
)

// 用来把一次键盘读取的内容和错误打包，通过channel从readInput传给菜单
type inputLine struct {
	text string
	err  error
}

func readInput(input io.Reader, done <-chan struct{}) <-chan inputLine {
	lines := make(chan inputLine)
	go func() {
		defer close(lines)
		reader := bufio.NewReader(input)
		for {
			text, err := reader.ReadString('\n')
			select {
			case lines <- inputLine{strings.TrimRight(text, "\r\n"), err}:
			case <-done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return lines
}

type serverEvent struct {
	frame protocol.Frame
	err   error
}

func readServer(conn net.Conn, done <-chan struct{}) <-chan serverEvent {
	// 等待回车时终端不消费推送，消息暂存在这里。
	events := make(chan serverEvent, 1024)
	go func() {
		defer close(events)
		decoder := json.NewDecoder(conn)
		for {
			var frame protocol.Frame
			err := decoder.Decode(&frame)
			if err != nil {
				err = fmt.Errorf("读取服务器消息失败: %w", err)
			}
			select {
			case events <- serverEvent{frame, err}:
			case <-done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return events
}

// 只有终端循环可以打印。读取网络和键盘的 goroutine 只传递数据。
type terminal struct {
	conn   net.Conn
	out    io.Writer
	input  <-chan inputLine
	events <-chan serverEvent
}

func (t *terminal) showPush(event serverEvent) error {
	if event.err != nil {
		return event.err
	}
	if event.frame.Kind != protocol.Push {
		return fmt.Errorf("收到意外的服务端消息: %q", event.frame.Kind)
	}
	fmt.Fprintln(t.out, event.frame.Text)
	return nil
}

func (t *terminal) readLine(prompt string) (string, error) {
	fmt.Fprintln(t.out, prompt)
	for {
		select {
		case line := <-t.input:
			return line.text, line.err
		case event := <-t.events:
			if err := t.showPush(event); err != nil {
				return "", err
			}
		}
	}
}

// 一次只发一个请求，收到完整 Reply 才返回，可同时显示聊天推送。
func (t *terminal) request(command string) (string, error) {
	if err := t.conn.SetDeadline(time.Now().Add(requestTimeout)); err != nil {
		return "", err
	}
	defer t.conn.SetDeadline(time.Time{})
	if _, err := fmt.Fprintln(t.conn, command); err != nil {
		return "", fmt.Errorf("发送请求失败: %w", err)
	}
	for event := range t.events {
		if event.err == nil && event.frame.Kind == protocol.Reply {
			return event.frame.Text, nil
		}
		if err := t.showPush(event); err != nil {
			return "", err
		}
	}
	return "", io.ErrUnexpectedEOF
}

// 菜单操作统一在这里打印结果和提示。按回车之前不会打印任何推送。
func (t *terminal) pause(reply string) error {
	if reply != "" {
		fmt.Fprintln(t.out, reply)
	}
	fmt.Fprintln(t.out, continuePrompt)
	if line := <-t.input; line.err != nil {
		return line.err
	}
	// 只处理已经排队的消息，持续有推送也能回到菜单。
	for pending := len(t.events); pending > 0; pending-- {
		if err := t.showPush(<-t.events); err != nil {
			return err
		}
	}
	return nil
}

func (t *terminal) privateMessage(username string) (string, error) {
	users, err := t.request("who")
	if err != nil {
		return "", err
	}
	fmt.Fprintln(t.out, users)
	toUser, err := t.readLine("请选择聊天用户(输入名字):")
	if err != nil {
		return "", err
	}
	if toUser == username {
		return "不能给自己发消息", nil
	}
	message, err := t.readLine("请输入私聊消息:")
	if err != nil {
		return "", err
	}
	return t.request("to|" + toUser + "|" + message)
}

func (t *terminal) run(username string) error {
	for {
		choice, err := t.readLine(menu)
		if err != nil {
			return err
		}
		var reply string
		switch choice {
		case "0":
			fmt.Fprintln(t.out, "退出程序")
			return nil
		case "1":
			reply, err = t.request("who")
		case "2":
			reply, err = t.privateMessage(username)
		case "3":
			var message string
			message, err = t.readLine("请输入公聊消息:")
			if err == nil {
				reply, err = t.request(message)
			}
		default:
			fmt.Fprintln(t.out, "请输入合法数字")
			continue
		}
		if err != nil {
			return err
		}
		if err := t.pause(reply); err != nil {
			return err
		}
	}
}

func runClient(conn net.Conn, input io.Reader, out io.Writer) error {
	done := make(chan struct{})
	defer close(done)
	t := terminal{conn: conn, out: out, input: readInput(input, done), events: readServer(conn, done)}
	fmt.Fprintln(out, "已连接到服务器")
	username, err := t.readLine("请输入用户名")
	if err != nil {
		return err
	}
	username = strings.TrimSpace(username)
	reply, err := t.request(protocol.FramedLoginPrefix + username)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, reply)
	return t.run(username)
}

func main() {
	conn, err := net.Dial("tcp", "localhost:8080")
	if err != nil {
		fmt.Println("连接失败:", err)
		return
	}
	defer conn.Close()
	if err := runClient(conn, os.Stdin, os.Stdout); err != nil && err != io.EOF {
		fmt.Println(err)
	}
}
