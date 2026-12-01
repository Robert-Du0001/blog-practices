package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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
	mode  string // ok / partial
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
	case "partial": // 块 0、1 持续失败，其余正常，模拟下到一半断了两块
		if idx == 0 || idx == 1 {
			return nil, fmt.Errorf("模拟中断：块 %d 服务不可用（第 %d 次）", idx, cnt)
		}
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

// Progress 记录一次下载任务的进度。Done[i] 为 true 表示第 i 块已完整落盘。
type Progress struct {
	URL  string `json:"url"`
	Size int64  `json:"size"`
	Done []bool `json:"done"`
}

func partPath(dst string) string { return dst + ".part" }
func metaPath(dst string) string { return dst + ".part.json" }

// saveProgress 原子写元数据：先写 .tmp 再 rename，进程被杀也不会留下半截 json。
func saveProgress(p Progress, path string) error {
	b, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func loadProgress(path string) (Progress, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Progress{}, err
	}
	var p Progress
	err = json.Unmarshal(b, &p)
	return p, err
}

func countDone(done []bool) int {
	c := 0
	for _, ok := range done {
		if ok {
			c++
		}
	}
	return c
}

// download 只下未完成的块；一块失败不再撤其余，已完成的块照常记进元数据。
func download(ctx context.Context, client *http.Client, url, dst string, cs []Chunk, prog *Progress, done *atomic.Int64) error {
	part := partPath(dst)
	meta := metaPath(dst)
	f, err := os.OpenFile(part, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	total := cs[len(cs)-1].End + 1
	if err := f.Truncate(total); err != nil { // 已有的 .part 不会被清空，已写块保留
		return err
	}

	stop := make(chan struct{})
	var pw sync.WaitGroup
	pw.Add(1)
	go func() {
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

	doneCh := make(chan int, len(cs)) // 完成的块号，交给单一协程写元数据
	errs := make(chan error, len(cs))
	var pg sync.WaitGroup
	pg.Add(1)
	go func() {
		defer pg.Done()
		for idx := range doneCh {
			prog.Done[idx] = true
			if e := saveProgress(*prog, meta); e != nil {
				errs <- e
			}
		}
	}()

	todo := 0
	var wg sync.WaitGroup
	for _, c := range cs {
		if prog.Done[c.Index] {
			continue // 已完成的块直接跳过，这是续传的落点
		}
		todo++
		wg.Add(1)
		go func(c Chunk) {
			defer wg.Done()
			if e := fetch(ctx, client, url, f, c, done); e != nil {
				errs <- e // 不再 cancel 其余：坏一块不该丢掉好块的进度
				return
			}
			doneCh <- c.Index
		}(c)
	}
	fmt.Printf("本次下载 %d 块（跳过已完成 %d 块）\n", todo, len(cs)-todo)
	wg.Wait()
	close(doneCh)
	pg.Wait()   // 等元数据协程把进度写完、错误发完
	close(errs) // 此时再关，避免往已关闭的通道发送

	var got []error
	for e := range errs {
		got = append(got, e)
	}
	for _, e := range got {
		fmt.Println("  [错误]", e)
	}
	if len(got) > 0 {
		f.Sync()
		return fmt.Errorf("%d 个环节失败，进度已保存，重跑只补未完成的块", len(got))
	}
	return f.Sync()
}

func run(mode, url, dst string) error {
	head, err := http.Head(url)
	if err != nil {
		return err
	}
	head.Body.Close()
	size := head.ContentLength
	cs := split(size, n)
	part, meta := partPath(dst), metaPath(dst)

	prog, err := loadProgress(meta)
	if err != nil || prog.URL != url || prog.Size != size || len(prog.Done) != n {
		prog = Progress{URL: url, Size: size, Done: make([]bool, n)}
		fmt.Println("新任务：没有可用元数据，从头开始")
	} else {
		fmt.Printf("续传：已有 %d/%d 块完成，只补剩下的\n", countDone(prog.Done), n)
	}
	if err := saveProgress(prog, meta); err != nil {
		return err
	}

	var done atomic.Int64
	for i, ok := range prog.Done {
		if ok {
			done.Add(cs[i].End - cs[i].Start + 1) // 已完成块的字节数要计入进度
		}
	}

	client := &http.Client{
		Timeout:   perReqTimeout,
		Transport: &faultRT{base: http.DefaultTransport, mode: mode, tried: map[int]int{}},
	}
	ctx, cancel := context.WithTimeout(context.Background(), batchTimeout)
	defer cancel()
	if err := download(ctx, client, url, dst, cs, &prog, &done); err != nil {
		return err
	}

	// 全部成功：校验 .part 的内容，验过才转正
	f, err := os.Open(part)
	if err != nil {
		return err
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		f.Close()
		return err
	}
	f.Close()
	want := sha256.Sum256(data)
	if !bytes.Equal(h.Sum(nil), want[:]) {
		return fmt.Errorf("校验失败：.part 内容与源文件不一致，不改名")
	}
	if err := os.Rename(part, dst); err != nil {
		return err
	}
	if err := os.Remove(meta); err != nil {
		return err
	}
	fmt.Println("校验通过：.part 已改名为正式文件，元数据已删除")
	fmt.Println("落盘 SHA256 :", hex.EncodeToString(h.Sum(nil)))
	return nil
}

func main() {
	srv := newServer()
	defer srv.Close()
	url := srv.URL + "/big.bin"
	want := sha256.Sum256(data)
	fmt.Println("原文件 SHA256:", hex.EncodeToString(want[:]))

	fmt.Println("\n=== 第一次：块 0、1 故障，其余 6 块照样留下 ===")
	fmt.Println("（预期：整批失败，但 big.bin.part 和元数据都还在）")
	if err := run("partial", url, "big.bin"); err != nil {
		fmt.Println("失败:", err)
	}

	fmt.Println("\n=== 第二次：重跑，只补没下的 2 块 ===")
	if err := run("ok", url, "big.bin"); err != nil {
		fmt.Println("失败:", err)
	}

	fmt.Println("\n=== 结果 ===")
	for _, name := range []string{"big.bin", "big.bin.part", "big.bin.part.json"} {
		if st, err := os.Stat(name); err == nil {
			fmt.Printf("  %-20s 存在，%d 字节\n", name, st.Size())
		} else {
			fmt.Printf("  %-20s 不存在\n", name)
		}
	}
}
