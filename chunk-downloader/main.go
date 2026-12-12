package main

import (
	"bytes"
	"context"
	"crypto/sha256"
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
	fileCount  = 6
	n          = 4 // 每个文件切几块
	latency    = 30 * time.Millisecond
	maxRetries = 2
	baseDelay  = 15 * time.Millisecond
	reqTimeout = 3 * time.Second
	batchMax   = 40 * time.Second
)

// 每个文件给不同大小、不同内容，拼错顺序或串到别的文件都验得出来。
var (
	fileData [][]byte
	wants    [fileCount][32]byte
)

func makeData(total, seed int) []byte {
	b := make([]byte, total)
	for i := range b {
		b[i] = byte((i*31 + i/7 + seed*17) % 251)
	}
	return b
}

func initData() {
	fileData = make([][]byte, fileCount)
	for i := range fileData {
		fileData[i] = makeData(1<<20+137+i*41, i+1) // 约 1 MiB，六个文件
		wants[i] = sha256.Sum256(fileData[i])
	}
}

// 靶场和第一篇同一个写法：服务端只读请求路径选数据，绝不读 Range。
// Range 的解析是 http.ServeContent 的事，下载器只能依赖协议。
func newServer() *httptest.Server {
	mux := http.NewServeMux()
	for i, d := range fileData {
		data, name := d, fmt.Sprintf("/file%d.bin", i)
		mux.HandleFunc(name, func(w http.ResponseWriter, r *http.Request) {
			// 坑：每个请求都要新建 Reader。bytes.Reader 的读偏移有状态，
			// 复用同一个实例，并发 Range 请求会读到错乱的位置。
			http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(data))
		})
	}
	return httptest.NewServer(mux)
}

type Chunk struct {
	Index      int
	Start, End int64
}

func split(size int64, n int) []Chunk {
	per := size / int64(n)
	cs := make([]Chunk, 0, n)
	for i := 0; i < n; i++ {
		s := int64(i) * per
		e := s + per - 1
		if i == n-1 {
			e = size - 1 // 兜底：除不尽的余数给最后一块
		}
		cs = append(cs, Chunk{Index: i, Start: s, End: e})
	}
	return cs
}

// Sem 是全局闸门：带缓冲 channel 当信号量，两层共用同一个实例。
type Sem struct{ ch chan struct{} }

func (s *Sem) acquire(ctx context.Context) error {
	select {
	case s.ch <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Sem) release() { <-s.ch }

// latencyRT 只用于演示：给每个 Range 请求加一点延迟，让并发差距看得出来；
// 顺便数请求数和最大在飞数，验证闸门确实生效。真实代码删掉它。
type latencyRT struct {
	base      http.RoundTripper
	delay     time.Duration
	fault     bool
	reqs      atomic.Int64
	inFlight  atomic.Int64
	maxFlight atomic.Int64
}

func (t *latencyRT) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Header.Get("Range") == "" {
		return t.base.RoundTrip(req) // HEAD 不计入
	}
	t.reqs.Add(1)
	cur := t.inFlight.Add(1)
	for {
		old := t.maxFlight.Load()
		if cur <= old || t.maxFlight.CompareAndSwap(old, cur) {
			break
		}
	}
	defer t.inFlight.Add(-1)

	if t.fault {
		var idx int
		fmt.Sscanf(req.URL.Path, "/file%d.bin", &idx)
		var start int64
		fmt.Sscanf(req.Header.Get("Range"), "bytes=%d-", &start)
		if idx == 2 && start > 0 {
			return nil, fmt.Errorf("模拟故障：file2 的非首块")
		}
	}
	time.Sleep(t.delay) // 模拟网络往返
	return t.base.RoundTrip(req)
}

// fetchOnce 只占住真正发请求的这段时间。退避等待不占闸门，名额能让给别人。
func fetchOnce(ctx context.Context, client *http.Client, url string, f *os.File, c Chunk, sem *Sem) (int64, error) {
	if err := sem.acquire(ctx); err != nil {
		return 0, err
	}
	defer sem.release()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", c.Start, c.End))
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		return 0, fmt.Errorf("期望 206，实际 %d", resp.StatusCode)
	}
	n, err := io.Copy(io.NewOffsetWriter(f, c.Start), resp.Body)
	if err != nil {
		return 0, err
	}
	if want := c.End - c.Start + 1; n != want {
		return 0, fmt.Errorf("写入 %d，期望 %d", n, want)
	}
	return n, nil
}

func fetch(ctx context.Context, client *http.Client, url string, f *os.File, c Chunk, sem *Sem) error {
	var last error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		select {
		case <-ctx.Done():
			return fmt.Errorf("块 %d 收到取消: %w", c.Index, ctx.Err())
		default:
		}
		if attempt > 0 {
			d := baseDelay * time.Duration(1<<(attempt-1))
			timer := time.NewTimer(d)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return fmt.Errorf("块 %d 收到取消: %w", c.Index, ctx.Err())
			}
		}
		if _, err := fetchOnce(ctx, client, url, f, c, sem); err != nil {
			last = err
			continue
		}
		return nil
	}
	return fmt.Errorf("重试 %d 次仍失败: %w", maxRetries, last)
}

// downloadOne 是第五篇单文件流程的精简版：HEAD → split → 并发块 → 校验 → 转正。
func downloadOne(ctx context.Context, client *http.Client, url, dst string, n int, sem *Sem, want [32]byte) error {
	head, err := http.Head(url)
	if err != nil {
		return err
	}
	head.Body.Close()
	cs := split(head.ContentLength, n)

	part := dst + ".part"
	f, err := os.OpenFile(part, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(head.ContentLength); err != nil {
		return err
	}

	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for _, c := range cs {
		wg.Add(1)
		go func(c Chunk) {
			defer wg.Done()
			if e := fetch(ctx, client, url, f, c, sem); e != nil {
				errCh <- fmt.Errorf("块 %d: %w", c.Index, e)
			}
		}(c)
	}
	wg.Wait()
	close(errCh)
	var errs []error
	for e := range errCh {
		errs = append(errs, e)
	}
	if len(errs) > 0 {
		return fmt.Errorf("%d 块失败，首个错误：%v", len(errs), errs[0])
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil { // Windows 下先关再改名
		return err
	}

	rf, err := os.Open(part)
	if err != nil {
		return err
	}
	h := sha256.New()
	_, err = io.Copy(h, rf)
	rf.Close()
	if err != nil {
		return err
	}
	if got := h.Sum(nil); !bytes.Equal(got, want[:]) {
		return fmt.Errorf("校验失败：SHA256 不一致，不改名")
	}
	return os.Rename(part, dst)
}

type Result struct {
	File string
	Cost time.Duration
	Err  error
}

// runBatch：外层 Worker Pool 控文件数，内层每文件 n 块，两层共用同一个 sem。
func runBatch(ctx context.Context, client *http.Client, baseURL, tag string, fileLimit, chunks, global int) []Result {
	sem := &Sem{ch: make(chan struct{}, global)}
	rt := client.Transport.(*latencyRT)
	rt.reqs.Store(0)
	rt.inFlight.Store(0)
	rt.maxFlight.Store(0)

	jobs := make(chan int)
	results := make(chan Result, fileCount)
	var wg sync.WaitGroup
	for w := 0; w < fileLimit; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				t0 := time.Now()
				url := fmt.Sprintf("%s/file%d.bin", baseURL, i)
				dst := fmt.Sprintf("%s-file%d.bin", tag, i)
				err := downloadOne(ctx, client, url, dst, chunks, sem, wants[i])
				results <- Result{File: fmt.Sprintf("file%d.bin", i), Cost: time.Since(t0), Err: err}
			}
		}()
	}
	for i := 0; i < fileCount; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	close(results)

	var out []Result
	for r := range results {
		out = append(out, r)
	}
	return out
}

func report(name string, rs []Result, rt *latencyRT, total time.Duration) {
	ok := 0
	var failed []string
	for _, r := range rs {
		if r.Err == nil {
			ok++
		} else {
			failed = append(failed, r.File)
			fmt.Printf("    [失败] %-12s %v\n", r.File, strings.ReplaceAll(r.Err.Error(), "\n", " "))
		}
	}
	fmt.Printf("%-24s 总耗时 %7v  Range请求 %2d  最大在飞 %d  成功 %d/%d\n",
		name, total.Round(time.Millisecond), rt.reqs.Load(), rt.maxFlight.Load(), ok, len(rs))
	if len(failed) > 0 {
		fmt.Printf("    失败清单（可单独重跑）：%v\n", failed)
	}
}

func main() {
	initData()
	srv := newServer()
	defer srv.Close()

	modes := []struct {
		name, tag string
		files, ch int
		global    int
	}{
		{"串行（1×4，闸门1）", "serial", 1, 4, 1},
		{"只内层（1×4，闸门4）", "inner", 1, 4, 4},
		{"两层+全局（3×4，闸门6）", "batch", 3, 4, 6},
	}
	for _, m := range modes {
		client := &http.Client{
			Timeout:   reqTimeout,
			Transport: &latencyRT{base: http.DefaultTransport, delay: latency},
		}
		ctx, cancel := context.WithTimeout(context.Background(), batchMax)
		t0 := time.Now()
		rs := runBatch(ctx, client, srv.URL, m.tag, m.files, m.ch, m.global)
		total := time.Since(t0)
		cancel()
		report(m.name, rs, client.Transport.(*latencyRT), total)
	}

	fmt.Println("\n=== 故障演示：file2 的非首块持续失败 ===")
	client := &http.Client{
		Timeout:   reqTimeout,
		Transport: &latencyRT{base: http.DefaultTransport, delay: latency, fault: true},
	}
	ctx, cancel := context.WithTimeout(context.Background(), batchMax)
	defer cancel()
	t0 := time.Now()
	rs := runBatch(ctx, client, srv.URL, "fault", 3, 4, 6)
	report("带故障的两层并发", rs, client.Transport.(*latencyRT), time.Since(t0))

	fmt.Println("\n本目录留下 serial-*.bin / inner-*.bin / batch-*.bin 和 fault-*.part，看完删掉即可。")
}
