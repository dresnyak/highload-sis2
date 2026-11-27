package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync/atomic"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	taskv1 "highload-sis2/gen/tasktracker/v1"
	"highload-sis2/internal/client/taskclient"
)

const description = "Bench task description: Lorem ipsum dolor sit amet, consectetur adipiscing elit."

var benchNamespace = uuid.MustParse("5c3a3b2e-8f0e-4c1a-9a57-3f5c1b2d7e10")

func benchKey(u int64, n int) string {
	return uuid.NewSHA1(benchNamespace, []byte(strconv.FormatInt(u, 10)+"/"+strconv.Itoa(n))).String()
}

func newCreateRequest(key string, n int) *taskv1.CreateTaskRequest {
	return &taskv1.CreateTaskRequest{
		Title:          "Bench task " + strconv.Itoa(n),
		Description:    description,
		Priority:       int32(n % 4),
		IdempotencyKey: key,
	}
}

type grpcCaller struct {
	c       config
	conn    *grpc.ClientConn
	client  taskv1.TaskServiceClient
	counter *taskclient.AttemptCounter
}

func newGRPCCaller(c config) (*grpcCaller, error) {
	counter := &taskclient.AttemptCounter{}
	conn, err := taskclient.Dial(c.grpcAddr, counter)
	if err != nil {
		return nil, err
	}
	return &grpcCaller{c: c, conn: conn, client: taskv1.NewTaskServiceClient(conn), counter: counter}, nil
}

func (g *grpcCaller) close()          { _ = g.conn.Close() }
func (g *grpcCaller) attempts() int64 { return g.counter.Attempts() }

func (g *grpcCaller) call(ctx context.Context, u int64, token string) result {
	ctx = taskclient.WithToken(ctx, token)
	var req, resp proto.Message
	var err error
	switch g.c.op {
	case "get":
		r := &taskv1.GetTaskRequest{Id: seededTaskID(g.c, u)}
		req = r
		resp, err = g.client.GetTask(ctx, r)
	case "list":
		r := &taskv1.ListTasksRequest{SortBy: taskv1.SortBy_SORT_BY_PRIORITY, PageSize: int32(g.c.listTasks)}
		req = r
		resp, err = g.client.ListTasks(ctx, r)
	case "create":
		r := newCreateRequest(uuid.NewString(), rand.IntN(1000))
		req = r
		resp, err = g.client.CreateTask(ctx, r)
	default:
		return result{err: fmt.Errorf("unknown op %q", g.c.op)}
	}
	res := result{err: err, sent: proto.Size(req)}
	if err == nil {
		res.recv = proto.Size(resp)
	}
	return res
}

type restCaller struct {
	c  config
	hc *http.Client
	n  atomic.Int64
}

func newRESTCaller(c config) *restCaller {
	return &restCaller{c: c, hc: newClientHTTP(c.concurrency)}
}

func (r *restCaller) attempts() int64 { return 0 }

func (r *restCaller) call(ctx context.Context, u int64, token string) result {
	h := http.Header{"Authorization": {"Bearer " + token}}
	var method, url string
	var body []byte
	switch r.c.op {
	case "get":
		method, url = http.MethodGet, r.c.httpURL+"/v1/tasks/"+strconv.FormatInt(seededTaskID(r.c, u), 10)
	case "list":
		method, url = http.MethodGet, r.c.httpURL+"/v1/tasks?sort=priority&limit="+strconv.Itoa(r.c.listTasks)
	case "create":
		method, url = http.MethodPost, r.c.httpURL+"/v1/tasks"
		req := newCreateRequest("", rand.IntN(1000))
		body, _ = json.Marshal(map[string]any{
			"title": req.GetTitle(), "description": req.GetDescription(), "priority": req.GetPriority(),
		})
		h.Set("Content-Type", "application/json")

		h.Set("Idempotency-Key", uuid.NewString())
	default:
		return result{err: fmt.Errorf("unknown op %q", r.c.op)}
	}

	res, err := taskclient.DoREST(ctx, r.hc, method, url, body, h)
	out := result{err: err, attempts: res.Attempts, sent: len(body), recv: len(res.Body)}
	if err == nil && res.Status >= 300 {
		out.err = fmt.Errorf("%s %s: HTTP %d: %s", method, url, res.Status, bytes.TrimSpace(res.Body))
	}

	if r.n.Add(1)%10 == 0 && out.err == nil {
		out.recvGzip = gzipSize(res.Body)
	}
	return out
}

func gzipSize(b []byte) int {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, _ = w.Write(b)
	_ = w.Close()
	return buf.Len()
}
