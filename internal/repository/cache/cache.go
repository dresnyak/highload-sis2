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
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker/v2"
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

	maxDirtyUsers = 200_000
	repairBatch   = 500
)

type Loader interface {
	Get(ctx context.Context, fromPrimary bool, userID, id int64) (model.Task, error)
	List(ctx context.Context, fromPrimary bool, f model.ListFilter) (model.ListResult, error)
}

type Stats struct {
	Hits                 int64
	Misses               int64
	InvalidationFailures int64
	RedisErrors          int64
}

type TaskCache struct {
	rdb     *redis.Client
	loader  Loader
	enabled bool
	log     *slog.Logger

	sf singleflight.Group
	br *gobreaker.CircuitBreaker[struct{}]

	hits, misses, invalidationFailures, redisErrors atomic.Int64

	dirtyMu       sync.Mutex
	dirty         map[int64]struct{}
	dirtyOverflow bool
}

const (
	DefaultPoolSize = 50
	minIdleConns    = 10
)

func NewRedis(addr string) *redis.Client {
	return NewRedisPool(addr, DefaultPoolSize)
}

func NewRedisPool(addr string, poolSize int) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:         addr,
		DialTimeout:  time.Second,
		PoolSize:     poolSize,
		MinIdleConns: min(minIdleConns, poolSize),

		ContextTimeoutEnabled: true,
	})
}

func New(rdb *redis.Client, loader Loader, enabled bool, log *slog.Logger) *TaskCache {
	return &TaskCache{rdb: rdb, loader: loader, enabled: enabled, log: log, dirty: map[int64]struct{}{}}
}

func (c *TaskCache) WithBreaker(br *gobreaker.CircuitBreaker[struct{}]) *TaskCache {
	c.br = br
	return c
}

func (c *TaskCache) Stats() Stats {
	return Stats{
		Hits:                 c.hits.Load(),
		Misses:               c.misses.Load(),
		InvalidationFailures: c.invalidationFailures.Load(),
		RedisErrors:          c.redisErrors.Load(),
	}
}

func (c *TaskCache) call(fn func() error) error {
	var err error
	if c.br == nil {
		err = fn()
	} else {
		_, err = c.br.Execute(func() (struct{}, error) { return struct{}{}, fn() })
	}
	if err != nil && !errors.Is(err, redis.Nil) {
		c.redisErrors.Add(1)
	}
	return err
}

func breakerRejected(err error) bool {
	return errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests)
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
	var vals []any
	err = c.call(func() error {
		var err error
		vals, err = c.rdb.MGet(rctx, verKey(uid), rwKey(uid)).Result()
		return err
	})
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
		c.logRedis(ctx, "cache: redis read failed, bypassing", err)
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
		c.logRedis(ctx, "cache: redis read failed, bypassing", err)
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
		err = c.call(func() error {
			_, err := c.rdb.TxPipelined(rctx, func(p redis.Pipeliner) error {
				p.Incr(rctx, verKey(userID))
				p.Set(rctx, rwKey(userID), 1, rwWindow)
				return nil
			})
			return err
		})
		cancel()
		if err == nil {
			return
		}
		if breakerRejected(err) {
			break
		}
		time.Sleep(time.Duration(attempt) * 5 * time.Millisecond)
	}

	c.invalidationFailures.Add(1)
	c.markDirty(userID)
	c.logRedis(ctx, "cache: invalidation failed, version will be bumped when Redis is back", err)
}

func (c *TaskCache) markDirty(userID int64) {
	c.dirtyMu.Lock()
	defer c.dirtyMu.Unlock()
	if len(c.dirty) >= maxDirtyUsers {
		c.dirtyOverflow = true
		return
	}
	c.dirty[userID] = struct{}{}
}

func (c *TaskCache) DirtyUsers() int {
	c.dirtyMu.Lock()
	defer c.dirtyMu.Unlock()
	return len(c.dirty)
}

func (c *TaskCache) RepairAfterOutage(ctx context.Context) {
	c.dirtyMu.Lock()
	users := make([]int64, 0, len(c.dirty))
	for uid := range c.dirty {
		users = append(users, uid)
	}
	overflow := c.dirtyOverflow
	c.dirty = map[int64]struct{}{}
	c.dirtyOverflow = false
	c.dirtyMu.Unlock()

	if overflow {
		c.log.ErrorContext(ctx, "cache: too many users written during the outage, some stay stale until TTL",
			"tracked", len(users))
	}
	for start := 0; start < len(users); start += repairBatch {
		chunk := users[start:min(start+repairBatch, len(users))]
		rctx, cancel := context.WithTimeout(ctx, time.Second)
		_, err := c.rdb.Pipelined(rctx, func(p redis.Pipeliner) error {
			for _, uid := range chunk {
				p.Incr(rctx, verKey(uid))
			}
			return nil
		})
		cancel()
		if err != nil {
			for _, uid := range users[start:] {
				c.markDirty(uid)
			}
			c.log.WarnContext(ctx, "cache: repair after outage failed, will retry", "err", err)
			return
		}
	}
	if len(users) > 0 {
		c.log.InfoContext(ctx, "cache: bumped versions of users written during the outage", "users", len(users))
	}
}

func (c *TaskCache) logRedis(ctx context.Context, msg string, err error) {
	if breakerRejected(err) {
		return
	}
	c.log.WarnContext(ctx, msg, "err", err)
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
	var b []byte
	err := c.call(func() error {
		var err error
		b, err = c.rdb.Get(rctx, key).Bytes()
		return err
	})
	if err != nil {
		if !errors.Is(err, redis.Nil) {
			c.logRedis(ctx, "cache: get failed, treating as miss", err)
		}
		return nil, false
	}
	return b, true
}

func (c *TaskCache) set(ctx context.Context, key string, value []byte) {
	rctx, cancel := redisCtx(ctx)
	defer cancel()
	if err := c.call(func() error { return c.rdb.Set(rctx, key, value, ttl()).Err() }); err != nil {
		c.logRedis(ctx, "cache: set failed", err)
	}
}
