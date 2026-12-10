package protocol

import "encoding/json"

const (
	// FramedLoginPrefix 放在用户名之前，表示客户端支持 JSON 回复。
	FramedLoginPrefix = "\x00tcp-chat/1 "

	Reply = "reply"
	Push  = "push"
)

// Frame 是服务端发出的一行 JSON。Reply 包含一个请求的完整结果，
// Text 为空也表示请求已结束。Push 是其他用户发来的消息或上线、下线通知。
type Frame struct {
	Kind string `json:"kind"`
	Text string `json:"text"`
}

func Encode(kind, text string) []byte {
	data, _ := json.Marshal(Frame{Kind: kind, Text: text}) // 两个字符串字段始终可以编码。
	return append(data, '\n')
}
