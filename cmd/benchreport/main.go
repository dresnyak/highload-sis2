package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	colProtocol = iota
	colOp
	colConcurrency
	colLabel
	colRequests
	colErrors
	colRetries
	colP50
	colP95
	colP99
	colMax
	colRPS
	colReqBytes
	colRespBytes
	colRespGzip
)

var header = []string{"protocol", "op", "concurrency", "label", "requests", "errors", "retries",
	"p50_ms", "p95_ms", "p99_ms", "max_ms", "rps", "req_bytes", "resp_bytes", "resp_gzip_bytes"}

func main() {
	in := flag.String("in", "bench/results/results.csv", "CSV with one row per cmd/bench run")
	out := flag.String("out", "bench/results/results.md", "markdown report to write")
	flag.Parse()
	if err := writeReport(*in, *out); err != nil {
		log.Fatal(err)
	}
}

func writeReport(in, out string) error {
	f, err := os.Open(in)
	if err != nil {
		return fmt.Errorf("open %s: %w", in, err)
	}
	defer f.Close()
	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return fmt.Errorf("read csv: %w", err)
	}
	if len(records) < 2 {
		return fmt.Errorf("%s has no results", in)
	}
	if strings.Join(records[0], ",") != strings.Join(header, ",") {
		return fmt.Errorf("%s: unexpected header %v", in, records[0])
	}

	type key struct{ label, op, conc string }
	byProto := map[key]map[string][]string{}
	var order []key
	var labels []string
	seenLabel := map[string]bool{}
	for _, r := range records[1:] {
		k := key{label: r[colLabel], op: r[colOp], conc: r[colConcurrency]}
		if byProto[k] == nil {
			byProto[k] = map[string][]string{}
			order = append(order, k)
		}
		byProto[k][r[colProtocol]] = r
		if !seenLabel[r[colLabel]] {
			seenLabel[r[colLabel]] = true
			labels = append(labels, r[colLabel])
		}
	}

	var b strings.Builder
	b.WriteString("# Результаты бенчмарка: gRPC vs REST/JSON (`cmd/bench`)\n\n")
	fmt.Fprintf(&b, "Сгенерировано `go run ./cmd/benchreport` из `%s` (%s).\n\n", in, time.Now().Format("2006-01-02"))
	b.WriteString("Латентность в мс (HdrHistogram) — полный вызов через nginx, включая ретраи. " +
		"req/s — число вызовов / длительность прогона. Payload — только тело сообщения: " +
		"`proto.Size` для gRPC, длина JSON-тела для REST; gzip — средний размер JSON-ответа после gzip " +
		"(каждый 10-й ответ). Заголовки HTTP и фрейминг HTTP/2 в размеры не входят.\n")

	for _, label := range labels {
		fmt.Fprintf(&b, "\n## %s\n\n", label)
		b.WriteString("| op | conc | protocol | p50 | p95 | p99 | max | req/s | req B | resp B | resp gzip B | errors | retries |\n")
		b.WriteString("|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
		for _, k := range order {
			if k.label != label {
				continue
			}
			for _, p := range []string{"grpc", "rest"} {
				r, ok := byProto[k][p]
				if !ok {
					continue
				}
				gz := r[colRespGzip]
				if gz == "" {
					gz = "—"
				}
				fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",
					r[colOp], r[colConcurrency], r[colProtocol], r[colP50], r[colP95], r[colP99], r[colMax],
					r[colRPS], r[colReqBytes], r[colRespBytes], gz, r[colErrors], r[colRetries])
			}
		}

		b.WriteString("\n**REST / gRPC** (во сколько раз REST больше; > 1 — gRPC лучше):\n\n")
		b.WriteString("| op | conc | p50 | p99 | req/s (gRPC / REST) | resp bytes (JSON / proto) |\n|---|---:|---:|---:|---:|---:|\n")
		for _, k := range order {
			g, okG := byProto[k]["grpc"]
			r, okR := byProto[k]["rest"]
			if k.label != label || !okG || !okR {
				continue
			}
			fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s |\n", k.op, k.conc,
				ratio(r[colP50], g[colP50]), ratio(r[colP99], g[colP99]),
				ratio(g[colRPS], r[colRPS]), ratio(r[colRespBytes], g[colRespBytes]))
		}
	}
	if err := os.WriteFile(out, []byte(b.String()), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", out, err)
	}
	return nil
}

func ratio(a, b string) string {
	x, err1 := strconv.ParseFloat(a, 64)
	y, err2 := strconv.ParseFloat(b, 64)
	if err1 != nil || err2 != nil || y == 0 {
		return "—"
	}
	return strconv.FormatFloat(x/y, 'f', 2, 64) + "×"
}
