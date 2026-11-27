package cache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/proto"

	taskv1 "highload-sis2/gen/tasktracker/v1"
	"highload-sis2/internal/model"
)

const (
	commandTimeout = 20 * time.Millisecond
	baseTTL        = 10 * time.Minute

	ttlJitter = 0.15

	rwWindow = 5 * time.Second

	invalidateAttempts = 3
)

type Loader interface {
	Get(ctx context.Context, fromPrimary bool, userID, id int64) (model.Task, error)
	List(ctx context.Context, fromPrimary bool, f model.ListFilter) (model.ListResult, error)
}

type Stats struct {
	Hits                 int64
	Misses               int64
	InvalidationFailures int64
}

type TaskCache struct {
	rdb     *redis.Client
	loader  Loader
	enabled bool
	log     *slog.Logger

	sf singleflight.Group

	hits, misses, invalidationFailures atomic.Int64
}

func NewRedis(addr string) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:        addr,
		DialTimeout: time.Second,

		ContextTimeoutEnabled: true,
	})
}

func New(rdb *redis.Client, loader Loader, enabled bool, log *slog.Logger) *TaskCache {
	return &TaskCache{rdb: rdb, loader: loader, enabled: enabled, log: log}
}

func (c *TaskCache) Stats() Stats {
	return Stats{Hits: c.hits.Load(), Misses: c.misses.Load(), InvalidationFailures: c.invalidationFailures.Load()}
}

func verKey(uid int64) string { return "u:" + strconv.FormatInt(uid, 10) + ":ver" }
func rwKey(uid int64) string  { return "u:" + strconv.FormatInt(uid, 10) + ":rw" }

func taskKey(uid, ver, id int64) string {
	return fmt.Sprintf("u:%d:v%d:task:%d", uid, ver, id)
}

func listKey(uid, ver int64, f model.ListFilter) string {
	return fmt.Sprintf("u:%d:v%d:list:%s", uid, ver, filterHash(f))
}

func filterHash(f model.ListFilter) string {
	statuses := make([]string, len(f.Statuses))
	for i, s := range f.Statuses {
		statuses[i] = string(s)
	}
	slices.Sort(statuses)
	sum := sha256.Sum256(fmt.Appendf(nil, "%d|%v|%d", f.SortBy, statuses, f.PageSize))
	return hex.EncodeToString(sum[:8])
}

func ttl() time.Duration {
	k := 1 - ttlJitter + rand.Float64()*2*ttlJitter
	return time.Duration(float64(baseTTL) * k)
}

func redisCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, commandTimeout)
}

func (c *TaskCache) userState(ctx context.Context, uid int64) (ver int64, fromPrimary bool, err error) {
	rctx, cancel := redisCtx(ctx)
	defer cancel()
	vals, err := c.rdb.MGet(rctx, verKey(uid), rwKey(uid)).Result()
	if err != nil {
		return 0, false, fmt.Errorf("read user cache state: %w", err)
	}
	if s, ok := vals[0].(string); ok {
		ver, _ = strconv.ParseInt(s, 10, 64)
	}
	return ver, vals[1] != nil, nil
}

func (c *TaskCache) GetTask(ctx context.Context, userID, id int64) (model.Task, error) {
	if !c.enabled {

		return c.loader.Get(ctx, true, userID, id)
	}

	ver, fromPrimary, err := c.userState(ctx, userID)
	if err != nil {

		c.log.WarnContext(ctx, "cache: redis read failed, bypassing", "err", err)
		c.misses.Add(1)
		return c.loader.Get(ctx, true, userID, id)
	}

	key := taskKey(userID, ver, id)
	if b, ok := c.get(ctx, key); ok {
		var p taskv1.Task
		if err := proto.Unmarshal(b, &p); err == nil {
			c.hits.Add(1)
			return model.TaskFromProto(&p), nil
		}
	}
	c.misses.Add(1)

	v, err, _ := c.sf.Do(key+sfSuffix(fromPrimary), func() (any, error) {
		t, err := c.loader.Get(ctx, fromPrimary, userID, id)
		if err != nil {
			return nil, err
		}
		if b, err := proto.Marshal(model.TaskToProto(t)); err == nil {
			c.set(ctx, key, b)
		}
		return t, nil
	})
	if err != nil {
		return model.Task{}, err
	}
	return v.(model.Task), nil
}

func (c *TaskCache) ListTasks(ctx context.Context, f model.ListFilter) (model.ListResult, error) {
	if !c.enabled {
		return c.loader.List(ctx, true, f)
	}

	ver, fromPrimary, err := c.userState(ctx, f.UserID)
	if err != nil {
		c.log.WarnContext(ctx, "cache: redis read failed, bypassing", "err", err)
		c.misses.Add(1)
		return c.loader.List(ctx, true, f)
	}

	if f.Cursor != "" {
		return c.loader.List(ctx, fromPrimary, f)
	}

	key := listKey(f.UserID, ver, f)
	if b, ok := c.get(ctx, key); ok {
		var p taskv1.ListTasksResponse
		if err := proto.Unmarshal(b, &p); err == nil {
			c.hits.Add(1)
			return model.ListFromProto(&p), nil
		}
	}
	c.misses.Add(1)

	v, err, _ := c.sf.Do(key+sfSuffix(fromPrimary), func() (any, error) {
		res, err := c.loader.List(ctx, fromPrimary, f)
		if err != nil {
			return nil, err
		}
		if b, err := proto.Marshal(model.ListToProto(res)); err == nil {
			c.set(ctx, key, b)
		}
		return res, nil
	})
	if err != nil {
		return model.ListResult{}, err
	}
	return v.(model.ListResult), nil
}

func (c *TaskCache) AfterWrite(ctx context.Context, userID int64) {
	if !c.enabled {
		return
	}

	base := context.WithoutCancel(ctx)
	var err error
	for attempt := 1; attempt <= invalidateAttempts; attempt++ {
		rctx, cancel := redisCtx(base)
		_, err = c.rdb.TxPipelined(rctx, func(p redis.Pipeliner) error {
			p.Incr(rctx, verKey(userID))
			p.Set(rctx, rwKey(userID), 1, rwWindow)
			return nil
		})
		cancel()
		if err == nil {
			return
		}

		time.Sleep(time.Duration(attempt) * 5 * time.Millisecond)
	}

	c.invalidationFailures.Add(1)
	c.log.ErrorContext(ctx, "cache: invalidation failed, stale reads possible until TTL",
		"user_id", userID, "err", err)
}

func sfSuffix(fromPrimary bool) string {
	if fromPrimary {
		return "|primary"
	}
	return "|replica"
}

func (c *TaskCache) get(ctx context.Context, key string) ([]byte, bool) {
	rctx, cancel := redisCtx(ctx)
	defer cancel()
	b, err := c.rdb.Get(rctx, key).Bytes()
	if err != nil {
		if !errors.Is(err, redis.Nil) {
			c.log.WarnContext(ctx, "cache: get failed, treating as miss", "key", key, "err", err)
		}
		return nil, false
	}
	return b, true
}

func (c *TaskCache) set(ctx context.Context, key string, value []byte) {
	rctx, cancel := redisCtx(ctx)
	defer cancel()
	if err := c.rdb.Set(rctx, key, value, ttl()).Err(); err != nil {
		c.log.WarnContext(ctx, "cache: set failed", "key", key, "err", err)
	}
}
