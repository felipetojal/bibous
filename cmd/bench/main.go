// Comando bench: gerador de carga e monitor usados nos testes da Parte 2.
//
//	bench load   -clients 8 -op write -size 10MiB -count 5 -prefix /e1 -out ops.csv -summary resumo.json
//	bench load   -clients 8 -op read  -count 5 -prefix /e1 ...
//	bench load   -clients 4 -op mixed -duration 120s -prefix /e9 ...
//	bench watch  -interval 250ms -out cluster.csv
//	bench verify -prefix /e1 -out verificacao.json
//
// O conteúdo de cada arquivo é gerado de forma determinística a partir do
// caminho remoto, então qualquer leitura pode ser conferida sem guardar
// cópias locais: o hash esperado é recalculado a partir do caminho.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/felipetojal/bibous/internal/client"
	"github.com/felipetojal/bibous/internal/storage"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "uso: bench <load|watch|verify> [flags]")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "load":
		err = runLoad(ctx, os.Args[2:])
	case "watch":
		err = runWatch(ctx, os.Args[2:])
	case "verify":
		err = runVerify(ctx, os.Args[2:])
	case "cpu":
		err = runCPU(os.Args[2:])
	default:
		err = fmt.Errorf("subcomando desconhecido %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "erro:", err)
		os.Exit(1)
	}
}

// ---------------------------------------------------------------------------
// Conteúdo determinístico

func seedFor(remote string) [32]byte { return sha256.Sum256([]byte("bibous-bench:" + remote)) }

// writeContent grava em w o conteúdo do arquivo remote com size bytes e
// devolve o SHA-256 dele.
func writeContent(w io.Writer, remote string, size int64) (string, error) {
	r := rand.NewChaCha8(seedFor(remote))
	h := sha256.New()
	buf := make([]byte, 1<<20)
	for left := size; left > 0; {
		n := int64(len(buf))
		if left < n {
			n = left
		}
		r.Read(buf[:n])
		if _, err := w.Write(buf[:n]); err != nil {
			return "", err
		}
		h.Write(buf[:n])
		left -= n
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func expectedHash(remote string, size int64) string {
	sum, _ := writeContent(io.Discard, remote, size)
	return sum
}

func fileHash(p string) (string, int64, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	return hex.EncodeToString(h.Sum(nil)), n, err
}

// ---------------------------------------------------------------------------
// Flags comuns

type common struct {
	master   string
	key      string
	replicas uint
	timeout  time.Duration
	parallel int
}

func (c *common) register(fs *flag.FlagSet) {
	fs.StringVar(&c.master, "master", envOr("BIBOUS_MASTER", "127.0.0.1:50051"), "endereço do mestre")
	fs.StringVar(&c.key, "key", "", "chave AES-256 (32 caracteres); vazia = sem criptografia")
	fs.UintVar(&c.replicas, "replicas", 0, "fator de replicação (0 = padrão do mestre)")
	fs.DurationVar(&c.timeout, "timeout", 60*time.Second, "timeout por RPC")
	fs.IntVar(&c.parallel, "parallel", 4, "blocos em paralelo por cliente")
}

func (c *common) newClient() (*client.Client, error) {
	return client.New(client.Config{
		MasterAddr: c.master, EncryptionKey: []byte(c.key), ReplicationFactor: uint32(c.replicas),
		RPCTimeout: c.timeout, Parallelism: c.parallel, Retries: 1,
	})
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// ---------------------------------------------------------------------------
// load

type opRecord struct {
	start    time.Time
	client   int
	op       string
	path     string
	bytes    int64
	latency  time.Duration
	ok       bool
	errClass string
	errText  string
}

func runLoad(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	var c common
	c.register(fs)
	clients := fs.Int("clients", 1, "clientes simultâneos")
	op := fs.String("op", "write", "write | read | mixed")
	sizeStr := fs.String("size", "1MiB", "tamanho dos arquivos (write/mixed)")
	count := fs.Int("count", 1, "operações por cliente (ignorado se -duration > 0)")
	duration := fs.Duration("duration", 0, "duração da carga (0 = usar -count)")
	readRatio := fs.Float64("read-ratio", 0.5, "fração de leituras no modo mixed")
	prefix := fs.String("prefix", "/bench", "diretório remoto")
	runID := fs.String("run", "", "identificador da execução (vai no nome dos arquivos)")
	pause := fs.Duration("pause", 0, "pausa entre operações de cada cliente")
	out := fs.String("out", "", "CSV com uma linha por operação")
	summary := fs.String("summary", "", "JSON com o resumo")
	label := fs.String("label", "", "rótulo livre gravado no resumo")
	tmpDir := fs.String("tmp", os.TempDir(), "diretório local para arquivos temporários")
	fs.Parse(args)

	usize, err := storage.ParseBytes(*sizeStr)
	if err != nil && *sizeStr != "0" {
		return fmt.Errorf("-size: %w", err)
	}
	size := int64(usize)
	if *runID == "" {
		*runID = strconv.FormatInt(time.Now().UnixNano()%1e9, 36)
	}

	cl, err := c.newClient()
	if err != nil {
		return err
	}
	defer cl.Close()

	if err := cl.MakeDir(ctx, *prefix, true); err != nil {
		return err
	}

	// Leituras usam os arquivos que já existem no diretório.
	var readable []string
	var readableSize = map[string]int64{}
	if *op == "read" || *op == "mixed" {
		entries, err := cl.List(ctx, *prefix)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if !e.IsDir && e.File != nil {
				readable = append(readable, e.Path)
				readableSize[e.Path] = int64(e.File.GetSize())
			}
		}
		if *op == "read" && len(readable) == 0 {
			return fmt.Errorf("nenhum arquivo em %s para ler", *prefix)
		}
		if c.key != "" {
			// Com cifra, o tamanho no mestre é o do conteúdo cifrado.
			for p, s := range readableSize {
				blocks := (s + client.MaxBlockSize - 1) / client.MaxBlockSize
				if blocks == 0 {
					blocks = 1
				}
				readableSize[p] = s - blocks*28
			}
		}
	}
	var mu sync.Mutex
	var written []string

	records := make(chan opRecord, 1024)
	var all []opRecord
	collected := make(chan struct{})
	go func() {
		for r := range records {
			all = append(all, r)
		}
		close(collected)
	}()

	var deadline time.Time
	if *duration > 0 {
		deadline = time.Now().Add(*duration)
	}
	var seq atomic.Int64

	var ru0 syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru0)
	begin := time.Now()

	var wg sync.WaitGroup
	for ci := 0; ci < *clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(ci), uint64(begin.UnixNano())))
			tmpIn := filepath.Join(*tmpDir, fmt.Sprintf("bench-%s-c%d-in", *runID, ci))
			tmpOut := filepath.Join(*tmpDir, fmt.Sprintf("bench-%s-c%d-out", *runID, ci))
			defer os.Remove(tmpIn)
			defer os.Remove(tmpOut)

			for i := 0; ; i++ {
				if ctx.Err() != nil {
					return
				}
				if deadline.IsZero() && i >= *count {
					return
				}
				if !deadline.IsZero() && time.Now().After(deadline) {
					return
				}

				kind := *op
				if kind == "mixed" {
					mu.Lock()
					haveFiles := len(readable)+len(written) > 0
					mu.Unlock()
					if haveFiles && rng.Float64() < *readRatio {
						kind = "read"
					} else {
						kind = "write"
					}
				}

				var rec opRecord
				if kind == "write" {
					remote := path.Join(*prefix, fmt.Sprintf("%s-c%03d-%06d", *runID, ci, seq.Add(1)))
					rec = doWrite(ctx, cl, tmpIn, remote, size)
					if rec.ok {
						mu.Lock()
						written = append(written, remote)
						readableSize[remote] = size
						mu.Unlock()
					}
				} else {
					mu.Lock()
					pool := append(append([]string(nil), readable...), written...)
					mu.Unlock()
					remote := pool[rng.IntN(len(pool))]
					mu.Lock()
					sz := readableSize[remote]
					mu.Unlock()
					rec = doRead(ctx, cl, tmpOut, remote, sz)
				}
				rec.client = ci
				records <- rec
				if *pause > 0 {
					time.Sleep(*pause)
				}
			}
		}(ci)
	}
	wg.Wait()
	elapsed := time.Since(begin)
	var ru1 syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru1)
	close(records)
	<-collected

	sort.Slice(all, func(i, j int) bool { return all[i].start.Before(all[j].start) })

	if *out != "" {
		if err := writeOps(*out, all); err != nil {
			return err
		}
	}
	s := summarize(all, elapsed)
	s["label"] = *label
	s["clients"] = *clients
	s["op"] = *op
	s["size_bytes"] = size
	s["encrypted"] = c.key != ""
	s["client_cpu_s"] = cpuSeconds(ru1) - cpuSeconds(ru0)
	s["run"] = *runID
	js, _ := json.MarshalIndent(s, "", "  ")
	if *summary != "" {
		if err := os.WriteFile(*summary, js, 0o644); err != nil {
			return err
		}
	}
	fmt.Println(string(js))
	return nil
}

func cpuSeconds(ru syscall.Rusage) float64 {
	return float64(ru.Utime.Sec+ru.Stime.Sec) + float64(ru.Utime.Usec+ru.Stime.Usec)/1e6
}

func classify(err error) string {
	switch {
	case err == nil:
		return ""
	case strings.Contains(err.Error(), "hash"), strings.Contains(err.Error(), "corromp"):
		return "integridade"
	case strings.Contains(err.Error(), "Unavailable"), strings.Contains(err.Error(), "unavailable"):
		return "indisponivel"
	case strings.Contains(err.Error(), "DeadlineExceeded"), strings.Contains(err.Error(), "deadline"):
		return "timeout"
	}
	return "outro"
}

func doWrite(ctx context.Context, cl *client.Client, tmp, remote string, size int64) opRecord {
	rec := opRecord{op: "write", path: remote, bytes: size}
	f, err := os.Create(tmp)
	if err == nil {
		_, err = writeContent(f, remote, size)
		if cerr := f.Close(); err == nil {
			err = cerr
		}
	}
	if err != nil {
		rec.start = time.Now()
		rec.errClass, rec.errText = "local", err.Error()
		return rec
	}
	rec.start = time.Now()
	_, err = cl.Upload(ctx, tmp, remote, client.UploadOptions{})
	rec.latency = time.Since(rec.start)
	rec.ok = err == nil
	if err != nil {
		rec.errClass, rec.errText = classify(err), err.Error()
	}
	return rec
}

func doRead(ctx context.Context, cl *client.Client, tmp, remote string, size int64) opRecord {
	rec := opRecord{op: "read", path: remote, bytes: size}
	rec.start = time.Now()
	_, err := cl.Download(ctx, remote, tmp)
	rec.latency = time.Since(rec.start)
	if err != nil {
		rec.errClass, rec.errText = classify(err), err.Error()
		return rec
	}
	// Confere o conteúdo contra o hash esperado (fora da latência medida).
	got, n, err := fileHash(tmp)
	if err != nil || n != size || got != expectedHash(remote, size) {
		rec.errClass, rec.errText = "integridade", "conteúdo baixado difere do gerado"
		return rec
	}
	rec.ok = true
	return rec
}

func writeOps(p string, recs []opRecord) error {
	f, err := os.Create(p)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	w.Write([]string{"start_unix_ms", "client", "op", "path", "bytes", "latency_ms", "ok", "err_class", "err"})
	for _, r := range recs {
		w.Write([]string{
			strconv.FormatInt(r.start.UnixMilli(), 10), strconv.Itoa(r.client), r.op, r.path,
			strconv.FormatInt(r.bytes, 10), fmt.Sprintf("%.3f", float64(r.latency.Microseconds())/1000),
			strconv.FormatBool(r.ok), r.errClass, strings.ReplaceAll(r.errText, "\n", " "),
		})
	}
	w.Flush()
	return w.Error()
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return math.NaN()
	}
	idx := p * float64(len(sorted)-1)
	lo, hi := int(math.Floor(idx)), int(math.Ceil(idx))
	return sorted[lo] + (sorted[hi]-sorted[lo])*(idx-float64(lo))
}

func summarize(recs []opRecord, elapsed time.Duration) map[string]any {
	out := map[string]any{"elapsed_s": elapsed.Seconds()}
	for _, kind := range []string{"write", "read", "all"} {
		var lat []float64
		var bytes int64
		total, ok := 0, 0
		errs := map[string]int{}
		for _, r := range recs {
			if kind != "all" && r.op != kind {
				continue
			}
			total++
			if r.ok {
				ok++
				bytes += r.bytes
				lat = append(lat, float64(r.latency.Microseconds())/1000)
			} else {
				errs[r.errClass]++
			}
		}
		if total == 0 {
			continue
		}
		sort.Float64s(lat)
		mean := 0.0
		for _, v := range lat {
			mean += v
		}
		if len(lat) > 0 {
			mean /= float64(len(lat))
		}
		k := map[string]any{
			"ops": total, "ok": ok, "failed": total - ok, "errors": errs,
			"success_rate": float64(ok) / float64(total),
			"bytes":        bytes, "throughput_MBps": float64(bytes) / 1e6 / elapsed.Seconds(),
			"ops_per_s": float64(ok) / elapsed.Seconds(),
		}
		// JSON não aceita NaN: sem nenhuma operação bem-sucedida, não há latência.
		if len(lat) > 0 {
			k["latency_ms_avg"], k["latency_ms_p50"] = mean, percentile(lat, 0.5)
			k["latency_ms_p95"], k["latency_ms_max"] = percentile(lat, 0.95), percentile(lat, 1)
		}
		out[kind] = k
	}
	return out
}

// ---------------------------------------------------------------------------
// watch: série temporal do estado do cluster (RF11), para medir detecção,
// janela de vulnerabilidade e tempo de recuperação.

func runWatch(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("watch", flag.ExitOnError)
	var c common
	c.register(fs)
	interval := fs.Duration("interval", 250*time.Millisecond, "intervalo entre amostras")
	out := fs.String("out", "", "CSV de saída (padrão: stdout)")
	fs.Parse(args)

	cl, err := c.newClient()
	if err != nil {
		return err
	}
	defer cl.Close()

	var w *csv.Writer
	if *out == "" {
		w = csv.NewWriter(os.Stdout)
	} else {
		f, err := os.Create(*out)
		if err != nil {
			return err
		}
		defer f.Close()
		w = csv.NewWriter(f)
	}
	w.Write([]string{"ts_unix_ms", "alive", "suspect", "dead", "draining", "healthy", "under_replicated", "unavailable", "pending", "nodes", "error"})
	w.Flush()

	t := time.NewTicker(*interval)
	defer t.Stop()
	for {
		now := time.Now()
		st, err := cl.ClusterStatus(ctx)
		row := []string{strconv.FormatInt(now.UnixMilli(), 10)}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			row = append(row, "", "", "", "", "", "", "", "", "", strings.ReplaceAll(err.Error(), "\n", " "))
		} else {
			count := map[string]int{}
			var nodes []string
			for _, n := range st.GetNodes() {
				count[n.GetStatus()]++
				nodes = append(nodes, n.GetNodeId()+"="+n.GetStatus())
			}
			sort.Strings(nodes)
			row = append(row,
				strconv.Itoa(count["ALIVE"]), strconv.Itoa(count["SUSPECT"]), strconv.Itoa(count["DEAD"]), strconv.Itoa(count["DRAINING"]),
				strconv.FormatUint(st.GetHealthyFiles(), 10), strconv.FormatUint(st.GetUnderReplicatedFiles(), 10),
				strconv.FormatUint(st.GetUnavailableFiles(), 10), strconv.FormatUint(st.GetPendingUploads(), 10),
				strings.Join(nodes, ";"), "")
		}
		w.Write(row)
		w.Flush()
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// ---------------------------------------------------------------------------
// cpu: custo isolado de cada etapa de processamento de um bloco de 4 MiB
// (gerar, SHA-256, AES-256-GCM), em MB/s de um núcleo. Ajuda a separar o
// custo do hash e da cifra do custo de rede/disco (E6).

func runCPU(args []string) error {
	fs := flag.NewFlagSet("cpu", flag.ExitOnError)
	dur := fs.Duration("duration", 2*time.Second, "tempo por etapa")
	out := fs.String("out", "", "JSON de saída")
	fs.Parse(args)

	block := make([]byte, 4<<20)
	rand.NewChaCha8([32]byte{1}).Read(block)
	key := []byte("0123456789abcdef0123456789abcdef")

	measure := func(fn func()) float64 {
		n := 0
		t0 := time.Now()
		for time.Since(t0) < *dur {
			fn()
			n++
		}
		return float64(n*len(block)) / 1e6 / time.Since(t0).Seconds()
	}
	res := map[string]float64{
		"sha256_MBps":       measure(func() { sha256.Sum256(block) }),
		"aes_gcm_seal_MBps": measure(func() { client.EncryptForBench(key, block) }),
		"aes_gcm_open_MBps": measure(func() { client.DecryptForBench(key, block) }),
	}
	js, _ := json.MarshalIndent(res, "", "  ")
	if *out != "" {
		if err := os.WriteFile(*out, js, 0o644); err != nil {
			return err
		}
	}
	fmt.Println(string(js))
	return nil
}

// ---------------------------------------------------------------------------
// verify: baixa todos os arquivos de um diretório e confere o conteúdo.

func runVerify(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	var c common
	c.register(fs)
	prefix := fs.String("prefix", "/bench", "diretório remoto")
	out := fs.String("out", "", "JSON de saída")
	workers := fs.Int("workers", 4, "downloads em paralelo")
	tmpDir := fs.String("tmp", os.TempDir(), "diretório local temporário")
	fs.Parse(args)

	cl, err := c.newClient()
	if err != nil {
		return err
	}
	defer cl.Close()

	entries, err := cl.List(ctx, *prefix)
	if err != nil {
		return err
	}
	type result struct {
		Path, Status, Detail string
	}
	var (
		mu      sync.Mutex
		results []result
		wg      sync.WaitGroup
		jobs    = make(chan client.Entry)
	)
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			tmp := filepath.Join(*tmpDir, fmt.Sprintf("bench-verify-%d-%d", os.Getpid(), w))
			defer os.Remove(tmp)
			for e := range jobs {
				r := result{Path: e.Path, Status: "ok"}
				size := int64(e.File.GetSize())
				if c.key != "" {
					blocks := int64(len(e.File.GetBlocks()))
					size -= blocks * 28
				}
				if _, err := cl.Download(ctx, e.Path, tmp); err != nil {
					r.Status, r.Detail = "falha_leitura", err.Error()
				} else if got, _, _ := fileHash(tmp); got != expectedHash(e.Path, size) {
					r.Status, r.Detail = "conteudo_errado", got
				}
				mu.Lock()
				results = append(results, r)
				mu.Unlock()
			}
		}(w)
	}
	for _, e := range entries {
		if !e.IsDir && e.File != nil {
			jobs <- e
		}
	}
	close(jobs)
	wg.Wait()

	ok := 0
	var bad []result
	for _, r := range results {
		if r.Status == "ok" {
			ok++
		} else {
			bad = append(bad, r)
		}
	}
	rate := 1.0
	if len(results) > 0 {
		rate = float64(ok) / float64(len(results))
	}
	rep := map[string]any{"prefix": *prefix, "files": len(results), "ok": ok, "integrity_rate": rate, "problems": bad,
		"checked_at": time.Now().Format(time.RFC3339)}
	js, _ := json.MarshalIndent(rep, "", "  ")
	if *out != "" {
		if err := os.WriteFile(*out, js, 0o644); err != nil {
			return err
		}
	}
	fmt.Println(string(js))
	if ok != len(results) {
		return errors.New("há arquivos com problema")
	}
	return nil
}
