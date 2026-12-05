package httpserver

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"highload-sis2/internal/apperr"
	"highload-sis2/internal/fault"
	"highload-sis2/internal/metrics"
	"highload-sis2/internal/model"
	"highload-sis2/internal/resilience"
	"highload-sis2/internal/service/auth"
	"highload-sis2/internal/service/task"
	"highload-sis2/internal/service/user"
)

const (
	RequestTimeout = 100 * time.Millisecond
	AuthTimeout    = time.Second
)

const maxBodyBytes = 64 << 10

type Handler struct {
	svc   *task.Service
	users *user.Service
	ttl   time.Duration
	log   *slog.Logger
}

type Options struct {
	Faults   fault.Config
	Limiter  *resilience.RateLimiter
	Bulkhead *resilience.Bulkhead
}

func New(svc *task.Service, users *user.Service, secret []byte, opts Options, log *slog.Logger) http.Handler {
	h := &Handler{svc: svc, users: users, ttl: user.DefaultTokenTTL, log: log}

	protected := http.NewServeMux()
	protected.HandleFunc("POST /v1/tasks", h.createTask)
	protected.HandleFunc("GET /v1/tasks", h.listTasks)
	protected.HandleFunc("GET /v1/tasks/{id}", h.getTask)
	protected.HandleFunc("PATCH /v1/tasks/{id}", h.updateTask)
	protected.HandleFunc("DELETE /v1/tasks/{id}", h.deleteTask)
	protected.HandleFunc("GET /v1/users/me", h.getMe)

	var next http.Handler = protected
	if opts.Limiter != nil {
		next = rateLimitMiddleware(opts.Limiter, h.writeError, next)
	}
	next = authMiddleware(secret, h.writeError, next)
	if opts.Faults.Enabled() {
		next = opts.Faults.HTTPMiddleware(next)
	}
	if opts.Bulkhead != nil {
		next = bulkheadMiddleware(opts.Bulkhead, h.writeError, next)
	}

	root := http.NewServeMux()
	root.Handle("POST /v1/users", withDeadline(AuthTimeout, http.HandlerFunc(h.register)))
	root.Handle("POST /v1/auth/login", withDeadline(AuthTimeout, http.HandlerFunc(h.login)))
	root.Handle("/", withDeadline(RequestTimeout, next))
	return metrics.HTTP(root)
}

func NewServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       90 * time.Second,
	}
}

func withDeadline(d time.Duration, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), d)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (h *Handler) createTask(w http.ResponseWriter, r *http.Request) {
	userID, _ := auth.UserID(r.Context())
	var body createTaskJSON
	if err := decodeJSON(r, &body); err != nil {
		h.writeError(w, r, err)
		return
	}
	t, created, err := h.svc.CreateTask(r.Context(), userID, model.CreateInput{
		Title:          body.Title,
		Description:    body.Description,
		Priority:       body.Priority,
		IdempotencyKey: r.Header.Get("Idempotency-Key"),
	})
	if err != nil {
		h.writeError(w, r, err)
		return
	}

	code := http.StatusOK
	if created {
		code = http.StatusCreated
		w.Header().Set("Location", "/v1/tasks/"+strconv.FormatInt(t.ID, 10))
	}
	h.writeTask(w, code, t)
}

func (h *Handler) getTask(w http.ResponseWriter, r *http.Request) {
	userID, _ := auth.UserID(r.Context())
	id, err := pathID(r)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	t, err := h.svc.GetTask(r.Context(), userID, id)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	h.writeTask(w, http.StatusOK, t)
}

func (h *Handler) updateTask(w http.ResponseWriter, r *http.Request) {
	userID, _ := auth.UserID(r.Context())
	id, err := pathID(r)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	version, err := parseIfMatch(r.Header.Get("If-Match"))
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	var body updateTaskJSON
	if err := decodeJSON(r, &body); err != nil {
		h.writeError(w, r, err)
		return
	}
	in, err := mergePatch(id, version, body)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	t, err := h.svc.UpdateTask(r.Context(), userID, in)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	h.writeTask(w, http.StatusOK, t)
}

func mergePatch(id, version int64, body updateTaskJSON) (model.UpdateInput, error) {
	in := model.UpdateInput{ID: id, ExpectedVersion: version}
	if body.Title.Null || body.Status.Null || body.Priority.Null {
		return in, apperr.New(apperr.KindInvalid, "title, status and priority cannot be null")
	}
	if body.Title.Set {
		in.Title = &body.Title.Value
	}
	if body.Description.Set {
		in.Description = &body.Description.Value
	}
	if body.Status.Set {
		s := model.Status(body.Status.Value)
		in.Status = &s
	}
	if body.Priority.Set {
		in.Priority = &body.Priority.Value
	}
	return in, nil
}

func (h *Handler) deleteTask(w http.ResponseWriter, r *http.Request) {
	userID, _ := auth.UserID(r.Context())
	id, err := pathID(r)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	if err := h.svc.DeleteTask(r.Context(), userID, id); err != nil {
		h.writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) listTasks(w http.ResponseWriter, r *http.Request) {
	userID, _ := auth.UserID(r.Context())
	var f model.ListFilter
	if err := parseListQuery(r, &f); err != nil {
		h.writeError(w, r, err)
		return
	}
	res, err := h.svc.ListTasks(r.Context(), userID, f)
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	out := listJSON{Tasks: make([]taskJSON, len(res.Tasks)), NextCursor: res.NextCursor}
	for i, t := range res.Tasks {
		out.Tasks[i] = toJSON(t)
	}
	writeJSON(w, http.StatusOK, out)
}

func parseListQuery(r *http.Request, f *model.ListFilter) error {
	q := r.URL.Query()
	for _, v := range q["status"] {
		for _, s := range strings.Split(v, ",") {
			if s = strings.TrimSpace(s); s != "" {
				f.Statuses = append(f.Statuses, model.Status(s))
			}
		}
	}
	switch q.Get("sort") {
	case "", "priority":
		f.SortBy = model.SortByPriority
	case "created_at":
		f.SortBy = model.SortByCreatedAt
	default:
		return apperr.New(apperr.KindInvalid, "sort must be priority or created_at")
	}
	if l := q.Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil {
			return apperr.New(apperr.KindInvalid, "limit must be a number")
		}
		f.PageSize = n
	}
	f.Cursor = q.Get("cursor")
	return nil
}

func pathID(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		return 0, apperr.New(apperr.KindInvalid, "id must be a positive integer")
	}
	return id, nil
}

func parseIfMatch(v string) (int64, error) {
	v = strings.TrimPrefix(strings.TrimSpace(v), "W/")
	v = strings.Trim(v, `"`)
	if v == "" {
		return 0, apperr.New(apperr.KindInvalid, "If-Match header with task version is required")
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 {
		return 0, apperr.New(apperr.KindInvalid, "If-Match must contain a task version")
	}
	return n, nil
}

func decodeJSON(r *http.Request, dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, maxBodyBytes))

	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return apperr.Wrap(apperr.KindInvalid, err, "invalid JSON body")
	}
	return nil
}

func (h *Handler) writeTask(w http.ResponseWriter, code int, t model.Task) {

	w.Header().Set("ETag", `"`+strconv.FormatInt(t.Version, 10)+`"`)
	writeJSON(w, code, toJSON(t))
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

type problem struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail,omitempty"`
}

func (h *Handler) writeError(w http.ResponseWriter, r *http.Request, err error) {
	kind := apperr.KindOf(err)
	code := apperr.HTTPStatus(kind)
	detail := err.Error()
	if kind == apperr.KindInternal {

		h.log.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		detail = ""
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(problem{
		Type:   "about:blank",
		Title:  http.StatusText(code),
		Status: code,
		Detail: detail,
	})
}
