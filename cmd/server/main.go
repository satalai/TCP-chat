package main

import (
	"bufio"
	"context"
	"database/sql"
	"flag"
	"fmt"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"

	"tcp-chat/internal/protocol"
)

// verbose 控制每个连接的日志（接入、断开、读写失败）
// 默认关：几千个连接压测的时候这些日志会把控制台刷爆，每条Println都是实打实的I/O
var verbose bool

// outQueueSize 是每个连接的发送队列长度（条数）。
// 队列满 = 这个客户端消费得比我们生产得慢，直接踢掉，不能让它拖累别人。
const outQueueSize = 1024

// maxBatch 是 writeLoop 一次 writev 最多合并的消息条数。
const maxBatch = 128

// kickedCount 统计被"队列满"踢掉的客户端数量，压测时可以接进 metrics 里看。
var kickedCount atomic.Int64

type user struct {
	conn   net.Conn
	name   string //受 userManager 的锁保护
	group  string //所在组，空串=大厅；受 userManager 的锁保护
	framed bool   // 登录时确定，之后不变

	out       chan []byte   //发送队列：所有要发给这个客户端的数据都先进这里
	done      chan struct{} //连接清理时关闭，通知写 goroutine 退出
	closeOnce sync.Once     //优雅关闭，sync.Once 保证只关一次 done，避免写 goroutine 卡死
	kickOnce  sync.Once     //踢人，sync.Once 保证只踢一次，避免写 goroutine 卡死
}

// newUser 创建一个新的 user 实例，conn 是这个用户的连接，name 是用户名。
func newUser(conn net.Conn, name string) *user {
	return &user{
		conn: conn,
		name: name,
		out:  make(chan []byte, outQueueSize),
		done: make(chan struct{}),
	}
}

// writeLoop 是这个连接唯一会调用 conn.Write 的地方。
// 慢客户端只会卡住它自己的 writeLoop，不会卡住广播方，更不会卡住锁。
func (u *user) writeLoop() {
	for {
		select {
		case data := <-u.out:
			// 队列里攒了多少就一次性取出多少，合成一次 writev 系统调用，
			// 比一条消息一次 Write 的吞吐高得多，队列也就不容易被冲满。
			bufs := net.Buffers{data} //使用net.Buffers可以一次性写入多个字节切片，用到后面的WriteTo方法调用writev，减少系统调用次数，提高性能
		drain: //drain 标签让我们可以 break 这个 select，继续往下 drain 队列
			for len(bufs) < maxBatch {
				select {
				case more := <-u.out:
					bufs = append(bufs, more)
				default:
					break drain
				}
			} //drain标签的范围到此结束，这样不用凑到maxBatch就能直接进到下面的发送逻辑
			if _, err := bufs.WriteTo(u.conn); err != nil {
				if verbose {
					fmt.Println("发送消息失败:", err)
				}
				u.conn.Close() //让读循环也报错退出，走统一的清理流程
				return
			}
		case <-u.done:
			return
		}
	}
}

// send 把数据放进发送队列u.out里，永远不阻塞。队列满就踢人。
// 因为不阻塞，所以可以安全地在持有 um 的锁时调用。
func (u *user) send(data []byte) {
	select {
	case u.out <- data:
	default:
		u.kick()
	}
}

func (u *user) pushFrame(text string) []byte {
	if u.framed {
		return protocol.Encode(protocol.Push, text)
	}
	return []byte(text + "\n")
}

const onlineUsersHeading = "在线用户:"

func (u *user) reply(request, text string) {
	if u.framed {
		u.send(protocol.Encode(protocol.Reply, text))
		return
	}
	// 兼容旧客户端的文本协议。新客户端不需要任何命令专用的结束标记。
	switch {
	case request == "who":
		u.send([]byte("WHO_BEGIN" + strings.TrimPrefix(text, onlineUsersHeading) + "\nWHO_END\n"))
	case strings.HasPrefix(request, "to|"):
		u.send([]byte(text + "\nTO_END\n"))
	case text != "":
		u.send([]byte(text + "\n"))
	}
}

// kick 强制断开一个跟不上的客户端。SetLinger(0) 让 Close 直接发 RST、丢掉内核里没发完的数据，
// 否则 Close 会老老实实把积压的数据发完再发 FIN，而这个客户端恰恰就是读不动的。
// 读循环随后会收到错误，走统一的清理流程。
func (u *user) kick() {
	u.kickOnce.Do(func() { //once结构+Do方法，保证在多个goroutine操作下只会执行一次踢人
		if verbose {
			fmt.Println("发送队列已满，踢掉:", u.conn.RemoteAddr())
		}
		kickedCount.Add(1)
		if tc, ok := u.conn.(*net.TCPConn); ok {
			tc.SetLinger(0)
		}
		u.conn.Close()
	})
}

// 这也是once数据类型，配合Do函数保证只执行一次Writeloop的关闭操作
func (u *user) shutdown() {
	u.closeOnce.Do(func() { close(u.done) })
}

// userManager 里 users 保持叫 users：startMetrics 如果只是 len(um.users) 或者 range 它，
// 切片换成 map 之后代码不用改。
type userManager struct { //维护三组索引，保证每次查询、删除用户都是O（1），空间换时间
	users  map[*user]struct{}            //所有在线用户
	byName map[string]*user              //名字 -> 用户，私聊/重名检查 O(1)
	groups map[string]map[*user]struct{} //组名 -> 成员，广播只遍历同组的人（"" = 大厅）
	sync.RWMutex
}

// 创建新的userManager
func newUserManager() *userManager {
	return &userManager{
		users:  make(map[*user]struct{}),
		byName: make(map[string]*user),
		groups: make(map[string]map[*user]struct{}),
	}
}

// 调用方必须已经持有写锁
// 把用户加入组的一个函数，若没有组就创建一个新的组，并把用户加入该组
func (um *userManager) addToGroupLocked(u *user) {
	//set 是组名对应的成员集合，map[*user]struct{} 只是为了 O(1) 查找和删除
	set := um.groups[u.group]
	if set == nil {
		set = make(map[*user]struct{})
		um.groups[u.group] = set
	}
	set[u] = struct{}{}
}

// 调用方必须已经持有写锁
// 将用户从组内删除
func (um *userManager) removeFromGroupLocked(u *user) {
	//set长这样：[*user]->struct{}
	set := um.groups[u.group]
	delete(set, u)
	if len(set) == 0 {
		delete(um.groups, u.group) //空组删掉，免得组名越攒越多
	}
}

// addUser 注册用户，名字已被占用返回 false。
func (um *userManager) addUser(u *user) bool {
	um.Lock()
	defer um.Unlock()
	if _, exists := um.byName[u.name]; exists {
		return false
	}
	um.users[u] = struct{}{}
	um.byName[u.name] = u //注册byName索引，方便私聊和重名检查
	um.addToGroupLocked(u)
	return true
}

func (um *userManager) removeUser(u *user) {
	um.Lock()
	defer um.Unlock()
	if _, ok := um.users[u]; !ok {
		return
	}
	delete(um.users, u)
	if um.byName[u.name] == u {
		delete(um.byName, u.name)
	}
	um.removeFromGroupLocked(u)
}

// renameUser 改名，新名字被别人占用返回 false。
func (um *userManager) renameUser(u *user, newName string) bool {
	um.Lock()
	defer um.Unlock()
	if newName == u.name {
		return true
	}
	if _, exists := um.byName[newName]; exists {
		return false
	}
	delete(um.byName, u.name)
	u.name = newName
	um.byName[newName] = u
	return true
}

// 其实就是换组
func (um *userManager) joinGroup(u *user, group string) {
	um.Lock()
	defer um.Unlock()
	if group == u.group {
		return
	}
	um.removeFromGroupLocked(u)
	u.group = group
	um.addToGroupLocked(u)
}

// 广播函数：只发给和发送者同组的人（组名空串=大厅，大厅的人互相可见）
// 持读锁的时间只有"遍历同组成员并入队"，入队不阻塞，所以锁很快就放。
func (um *userManager) broadcast(sender *user, message string) {
	um.RLock()
	text := sender.name + ": " + message
	plain := []byte(text + "\n")
	var framed []byte
	for u := range um.groups[sender.group] {
		if u == sender {
			continue
		}
		if !u.framed {
			u.send(plain)
			continue
		}
		if framed == nil {
			framed = u.pushFrame(text) // 相同格式的接收者共用一份数据。
		}
		u.send(framed)
	}
	um.RUnlock()
}

// handlePrivateMessage 向接收者推送私聊，并把回执返回给请求分发层。
func (um *userManager) handlePrivateMessage(sender *user, msg string) string {
	// 用 SplitN 限制成 3 段：消息内容里自带 "|" 时才不会被截断。
	parts := strings.SplitN(msg, "|", 3)
	if len(parts) < 3 || parts[1] == "" {
		return "消息格式不正确，请使用 to|用户名|消息内容"
	}
	//要发送的目标用户名
	remoteName := parts[1]
	content := parts[2]

	if content == "" {
		return "消息内容不能为空"
	}

	// 查找目标用户，同时在锁里把 sender.name 读出来（name 会被并发的 rename 修改）
	um.RLock()
	remoteUser := um.byName[remoteName] //map O(1)查找
	senderName := sender.name
	um.RUnlock()

	if remoteUser == nil {
		return "用户不存在"
	}

	// 先发给对方，再回执给发送者。remoteName 就是查询时用的名字，不用再读 remoteUser.name
	remoteUser.send(remoteUser.pushFrame(senderName + ": " + content))
	return "已发送给 " + remoteName + ": " + content
}

// listUsers 把在线用户拼成一份完整结果。
func (um *userManager) listUsers() string {
	um.RLock()
	names := make([]string, 0, len(um.byName))
	for name := range um.byName {
		names = append(names, name)
	}
	um.RUnlock()

	sort.Strings(names) //map 遍历顺序是随机的，排个序让每次看到的编号稳定

	var sb strings.Builder
	sb.WriteString(onlineUsersHeading)
	for i, name := range names {
		fmt.Fprintf(&sb, "\n%d.%s", i+1, name)
	}
	return sb.String()
}

// readUser 读取客户端发来的用户名，创建一个 user 实例。读失败返回 nil。
func readUser(conn net.Conn, reader *bufio.Reader) *user {
	name, err := reader.ReadString('\n')
	if err != nil {
		//连上都还没报名就断了（比如探测连接），默认不打
		if verbose {
			fmt.Println("读取用户名失败:", err)
		}
		return nil
	}
	name, framed := strings.CutPrefix(name, protocol.FramedLoginPrefix)
	u := newUser(conn, strings.TrimSpace(name))
	u.framed = framed
	return u
}

func handleConnection(conn net.Conn, userManager *userManager, db *sql.DB) {
	// 不管从哪条路径退出，连接都要关（原来读用户名失败时是漏关的）
	defer conn.Close()

	// 同一个连接必须复用同一个 Reader，因为 Reader 会缓存已读取的数据。
	reader := bufio.NewReader(conn)
	currentUser := readUser(conn, reader)

	if currentUser == nil {
		return
	}

	// 注册之前还没有 writeLoop，这里直接写；写完就关，只有一行，不会卡。
	if !userManager.addUser(currentUser) {
		conn.Write(currentUser.pushFrame("用户名已被占用，请换一个名字重新连接"))
		return
	}

	go currentUser.writeLoop()
	if currentUser.framed {
		currentUser.send(protocol.Encode(protocol.Reply, "用户名设置成功"))
	}

	defer func() {
		userManager.removeUser(currentUser) //先摘掉，之后的广播就不会再往它的队列里塞
		userManager.broadcast(currentUser, "下线了")
		currentUser.shutdown() //通知 writeLoop 退出
	}()

	if verbose {
		fmt.Println("处理客户端请求:", conn.RemoteAddr().String())
	}

	//广播发送上线消息
	userManager.broadcast(currentUser, "上线了")
	// 持续读取客户端消息
	for {
		msg, err := reader.ReadString('\n')
		if err != nil {
			//EOF是对方正常关了连接，压测收尾时一大片，默认不打
			if verbose {
				fmt.Println("读取消息失败:", err)
			}
			return
		}

		// 客户端每条消息末尾带换行；只去除协议分隔符。
		msg = strings.TrimRight(msg, "\r\n")

		// 新客户端的每个请求都只在这里发送一次完整回复，包括错误和空回复。
		currentUser.reply(msg, userManager.handleRequest(currentUser, db, msg))
	}
}

// 新命令在这里分发。处理完成后返回要显示的文字，由 handleConnection 统一回复。
func (um *userManager) handleRequest(currentUser *user, db *sql.DB, msg string) string {
	switch {
	case msg == "who":
		return um.listUsers()
	case strings.HasPrefix(msg, "/history"):
		return um.handleHistory(currentUser, db, strings.TrimSpace(strings.TrimPrefix(msg, "/history")))
	case strings.HasPrefix(msg, "rename|"):
		newName := strings.TrimSpace(msg[len("rename|"):])
		if newName == "" {
			return "新用户名不能为空"
		}
		if !um.renameUser(currentUser, newName) {
			return "用户名已被占用: " + newName
		}
		return "用户名已修改为: " + newName
	case strings.HasPrefix(msg, "join|"):
		// join|组名 换个组；组名留空就回大厅。
		group := strings.TrimSpace(msg[len("join|"):])
		um.joinGroup(currentUser, group)
		if group == "" {
			return "已回到大厅"
		}
		return "已加入组: " + group
	case strings.HasPrefix(msg, "to|"):
		return um.handlePrivateMessage(currentUser, msg)
	default:
		um.broadcast(currentUser, msg)
		um.RLock()
		sender := currentUser.name
		um.RUnlock()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		id, err := saveMessage(ctx, db, sender, msg)
		if err != nil {
			fmt.Println("saveMessage错误：", err)
			if currentUser.framed {
				return "消息已广播，但保存历史失败"
			}
			return ""
		}
		fmt.Println("消息id：", id)
		return ""
	}
}

func (um *userManager) handleHistory(currentUser *user, db *sql.DB, text string) string {
	if text == "" {
		text = "0"
	}
	beforeID, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return "消息ID必须是有效的整数。"
	}
	um.RLock()
	sender := currentUser.name
	um.RUnlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	msgs, err := listRecentMessages(ctx, db, sender, beforeID)
	if err != nil {
		fmt.Println("查询历史消息失败", err)
		return fmt.Sprintf("查询历史消息失败：%v", err)
	}
	if len(msgs) == 0 {
		return "没有更多历史消息"
	}
	var result strings.Builder
	for i, item := range msgs {
		if i > 0 {
			result.WriteByte('\n')
		}
		fmt.Fprintf(&result, "历史消息 #%d %s", item.ID, item.Content)
	}
	return result.String()
}

func main() {
	//可选日志开关：想看每个连接的进出细节就加 -verbose
	flag.BoolVar(&verbose, "verbose", false, "print per-connection logs;off by default")
	flag.Parse()

	//连接MySQL
	cfg := mysql.NewConfig()
	cfg.User = "go_writer"
	cfg.Addr = "127.0.0.1"
	cfg.Net = "tcp"
	cfg.DBName = "learn_sql"
	cfg.Passwd = os.Getenv("MYSQL_WRITER_PASSWORD")
	fmt.Println("已读取密码", cfg.Passwd != "")
	fmt.Println(cfg.User, cfg.Addr, cfg.Net, cfg.DBName)

	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		fmt.Println("连接器创建错误:", err)
		return
	}

	db := sql.OpenDB(connector)
	defer db.Close()

	pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err = db.PingContext(pingCtx); err != nil {
		fmt.Println("MySQL连接失败：", err)
		return
	}
	fmt.Println("MYSQL 连接成功")

	defer cancel()

	//启用pprof
	go func() {
		addr := "127.0.0.1:6060"
		fmt.Println("pprof listening at http://" + addr + "/debug/pprof/")
		err := http.ListenAndServe(addr, nil)
		if err != nil {
			fmt.Println("pprof server stopped:", err)
		}
	}()
	//创建listener监听本地8080端口的tcp连接
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		fmt.Println("监听失败:", err)
		return
	}
	defer listener.Close()

	userManager := newUserManager()

	//启用metrics采样和HTTP接口
	startMetrics(userManager)

	fmt.Println("Server 已启动，监听 :8080")
	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("接收连接失败:", err)
			continue
		}

		go handleConnection(conn, userManager, db)
	}
}

func saveMessage(ctx context.Context, db *sql.DB, sender, content string) (int64, error) {

	result, err := db.ExecContext(ctx,
		"INSERT INTO messages (sender,content) VALUES (?,?)",
		sender, content)
	if err != nil {
		return 0, err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return 0, err
	}
	return id, nil
}

type Message struct {
	ID      int64
	Content string
}

func listRecentMessages(ctx context.Context, db *sql.DB, sender string, beforeID int64) ([]Message, error) {
	query := "SELECT id,content FROM messages WHERE sender = ?"
	args := []any{sender}
	msgs := []Message{}

	if beforeID > 0 {
		query += " AND id < ?"
		args = append(args, beforeID)
	}

	query += " ORDER BY id DESC LIMIT 2"
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		fmt.Println("查询错误:", err)
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var msg Message

		if err := rows.Scan(&msg.ID, &msg.Content); err != nil {
			return nil, fmt.Errorf("Scan错误：%w", err)
		}
		msgs = append(msgs, msg)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("遍历消息失败：%w", err)
	}

	return msgs, nil
}
