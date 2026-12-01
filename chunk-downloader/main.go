package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	size = 10<<20 + 123 // 故意不整除，好看清最后一块的兜底
	n    = 8

	maxRetries    = 3
	baseDelay     = 20 * time.Millisecond
	perReqTimeout = 2 * time.Second
	batchTimeout  = 10 * time.Second
)

// 内容随位置变化：第一篇那种填满同一个字节的数据，拼错顺序看不出来。
func makeData(total int) []byte {
	b := make([]byte, total)
	for i := range b {
		b[i] = byte((i*31 + i/7) % 251)
	}
	return b
}

// 测试文件放包级一份，服务端和 main 共用，main 拿它算 SHA256。
var data = makeData(size)

// newServer 和第一篇一样：handler 只有一行 ServeContent，Range 一概不碰。
func newServer() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			// 坑：每个请求都必须新建一个 Reader。
			// bytes.Reader 的读偏移是有状态的，复用同一个实例，
			// 这一篇的 8 个并发 Range 请求会读到错乱的位置。
			http.ServeContent(w, r, "big.bin", time.Time{}, bytes.NewReader(data))
		}))
}

// Chunk 表示一段闭区间 [Start, End]，两端都包含。
type Chunk struct {
	Index      int
	Start, End int64
}

// split 把 size 字节的文件切成 n 段：互不重叠、首尾相接、覆盖 [0, size-1]。
func split(size int64, n int) []Chunk {
	per := size / int64(n)
	cs := make([]Chunk, 0, n)
	for i := 0; i < n; i++ {
		s := int64(i) * per
		e := s + per - 1
		if i == n-1 {
			e = size - 1 // 兜底：除不尽的余数全归最后一块
		}
		cs = append(cs, Chunk{Index: i, Start: s, End: e})
	}
	return cs
}

// faultRT 是客户端侧的故障注入，只为演示，真实代码删掉它、client 用默认 Transport 即可。
// 它读的是自己发出去的 Range 头，跟服务端实现无关。
type faultRT struct {
	base  http.RoundTripper
	mode  string // flaky / fatal / timeout
	mu    sync.Mutex
	tried map[int]int
}

func (f *faultRT) RoundTrip(req *http.Request) (*http.Response, error) {
	var start int64
	if rg := req.Header.Get("Range"); strings.HasPrefix(rg, "bytes=") {
		fmt.Sscanf(rg, "bytes=%d-", &start)
	}
	idx := int(start / (size / n))
	f.mu.Lock()
	f.tried[idx]++
	cnt := f.tried[idx]
	f.mu.Unlock()

	switch f.mode {
	case "flaky": // 块 0 前两次断开，第三次放行
		if idx == 0 && cnt <= 2 {
			return nil, fmt.Errorf("模拟网络抖动：块 0 第 %d 次请求断开", cnt)
		}
	case "fatal": // 块 0 持续 500（快速失败，好演示取消传播）；其余块慢一点，还在下载时就被撤
		if idx == 0 {
			return nil, fmt.Errorf("模拟服务端故障：块 0 持续返回 500")
		}
		time.Sleep(400 * time.Millisecond)
	case "timeout": // 所有请求卡住，触发单请求超时
		time.Sleep(300 * time.Millisecond)
	}
	return f.base.RoundTrip(req)
}

// fetchOnce 下载一块并写进对应区间，顺手把成功写入的字节数累加到 done。
func fetchOnce(ctx context.Context, client *http.Client, url string, f *os.File, c Chunk, done *atomic.Int64) error {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil) // 带上 ctx，cancel 才能真正掐断请求
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", c.Start, c.End))
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("期望 206，实际 %d", resp.StatusCode)
	}
	w := io.NewOffsetWriter(f, c.Start) // 内部走 WriteAt，不动共享偏移
	written, err := io.Copy(w, resp.Body)
	if err != nil {
		return err
	}
	want := c.End - c.Start + 1
	if written != want {
		return fmt.Errorf("写入 %d 字节，期望 %d", written, want)
	}
	done.Add(written) // 原子加：8 个协程同时加也不会丢
	return nil
}

// fetch 单块重试：指数退避，次数有上限，每一轮都检查取消。
func fetch(ctx context.Context, client *http.Client, url string, f *os.File, c Chunk, done *atomic.Int64) error {
	var last error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		select { // 取消要能打断退避等待
		case <-ctx.Done():
			return fmt.Errorf("块 %d 收到取消，放弃: %w", c.Index, ctx.Err())
		default:
		}
		if attempt > 0 {
			d := baseDelay * time.Duration(1<<(attempt-1)) // 20ms, 40ms, 80ms...
			fmt.Printf("  块 %d 第 %d 次重试，退避 %v\n", c.Index, attempt, d)
			timer := time.NewTimer(d)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return fmt.Errorf("块 %d 收到取消，放弃: %w", c.Index, ctx.Err())
			}
		}
		if err := fetchOnce(ctx, client, url, f, c, done); err != nil {
			last = err
			continue
		}
		return nil
	}
	return fmt.Errorf("块 %d 重试 %d 次仍失败: %w", c.Index, maxRetries, last)
}

// download 负责整批：整批 ctx、单块失败触发取消、进度单行刷新。
func download(parent context.Context, client *http.Client, url, dst string, cs []Chunk, done *atomic.Int64) error {
	ctx, cancel := context.WithCancel(parent) // 一块失败就 cancel 掉其余
	defer cancel()

	f, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer f.Close()
	total := cs[len(cs)-1].End + 1
	if err := f.Truncate(total); err != nil {
		return err
	}

	stop := make(chan struct{})
	var pw sync.WaitGroup
	pw.Add(1)
	go func() { // 进度单独一个协程打印，不和各块的日志抢输出
		defer pw.Done()
		tk := time.NewTicker(300 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-tk.C:
				p := float64(done.Load()) / float64(total) * 100
				fmt.Printf("\r  进度 %5.1f%%  %d/%d 字节", p, done.Load(), total)
			case <-stop:
				return
			}
		}
	}()
	defer func() { close(stop); pw.Wait(); fmt.Println() }()

	errs := make(chan error, len(cs))
	var wg sync.WaitGroup
	for _, c := range cs {
		wg.Add(1)
		go func(c Chunk) {
			defer wg.Done()
			if err := fetch(ctx, client, url, f, c, done); err != nil {
				cancel() // 一块彻底失败，撤掉其余正在跑的块
				errs <- err
			}
		}(c)
	}
	wg.Wait()
	close(errs)
	var got []error
	for e := range errs {
		got = append(got, e)
	}
	for _, e := range got {
		fmt.Println("  [错误]", e)
	}
	if len(got) > 0 {
		return fmt.Errorf("%d/%d 块失败", len(got), len(cs))
	}
	return f.Sync()
}

func newClient(mode string) *http.Client {
	return &http.Client{
		Timeout: perReqTimeout,
		Transport: &faultRT{
			base:  http.DefaultTransport,
			mode:  mode,
			tried: map[int]int{},
		},
	}
}

func run(mode, url, dst string) error {
	var done atomic.Int64
	client := newClient(mode)
	ctx, cancel := context.WithTimeout(context.Background(), batchTimeout)
	defer cancel()

	head, err := http.Head(url) // HEAD 用默认 client，不走故障注入
	if err != nil {
		return err
	}
	head.Body.Close()
	cs := split(head.ContentLength, n)
	fmt.Printf("文件 %d 字节，切成 %d 块（模式 %s）\n", head.ContentLength, len(cs), mode)

	err = download(ctx, client, url, dst, cs, &done)
	fmt.Printf("完成字节: %d/%d\n", done.Load(), head.ContentLength)
	return err
}

func main() {
	srv := newServer()
	defer srv.Close()
	url := srv.URL + "/big.bin"

	fmt.Println("=== 场景一：块 0 抖两次，靠重试补齐 ===")
	if err := run("flaky", url, "big-flaky.bin"); err != nil {
		fmt.Println("失败:", err)
	} else {
		f, _ := os.Open("big-flaky.bin")
		h := sha256.New()
		io.Copy(h, f)
		f.Close()
		want := sha256.Sum256(data)
		fmt.Println("原文件 SHA256:", hex.EncodeToString(want[:]))
		fmt.Println("落盘 SHA256 :", hex.EncodeToString(h.Sum(nil)))
	}

	fmt.Println("\n=== 场景二：块 0 彻底失败，重试耗尽后取消其余正在下载的块 ===")
	if err := run("fatal", url, "big-fatal.bin"); err != nil {
		fmt.Println("失败:", err)
	}

	fmt.Println("\n=== 场景三：单请求超时（client.Timeout）===")
	client := newClient("timeout")
	client.Timeout = 100 * time.Millisecond // 调小一点，专门演示超时
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	req.Header.Set("Range", "bytes=0-1023")
	start := time.Now()
	_, err := client.Do(req)
	fmt.Printf("请求耗时 %v，错误: %v\n", time.Since(start).Round(10*time.Millisecond), err)
	if errors.Is(err, context.DeadlineExceeded) {
		fmt.Println("（context 超时，可被 fetch 的重试逻辑接管）")
	}
}
