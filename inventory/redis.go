package inventory

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

// claimScript decrements stock only if a unit remains, atomically, because
// Redis runs a script to completion before serving any other command. It is
// idempotent per key: a retried purchase gets its original version back
// instead of a second unit.
//
// KEYS[1] stock hash (available, version), KEYS[2] claims hash (key -> version)
// ARGV[1] idempotency key
// Returns the installed version, -1 when sold out, -2 for an unknown SKU.
var claimScript = redis.NewScript(`
local prev = redis.call('HGET', KEYS[2], ARGV[1])
if prev then return tonumber(prev) end
local available = tonumber(redis.call('HGET', KEYS[1], 'available'))
if available == nil then return -2 end
if available <= 0 then return -1 end
redis.call('HINCRBY', KEYS[1], 'available', -1)
local version = redis.call('HINCRBY', KEYS[1], 'version', 1)
redis.call('HSET', KEYS[2], ARGV[1], version)
return version
`)

// releaseScript returns a claimed unit once per key. The claim stays in the
// claims hash, so the same key can never take a second unit either.
//
// KEYS[1] stock hash, KEYS[2] claims hash, KEYS[3] released hash
// ARGV[1] idempotency key
// Returns 1 if a unit went back, 0 if there was nothing to return.
var releaseScript = redis.NewScript(`
if redis.call('HEXISTS', KEYS[2], ARGV[1]) == 0 then return 0 end
if redis.call('HSETNX', KEYS[3], ARGV[1], 1) == 0 then return 0 end
redis.call('HINCRBY', KEYS[1], 'available', 1)
redis.call('HINCRBY', KEYS[1], 'version', 1)
return 1
`)

// StockKey, ClaimsKey and ReleasedKey name the Redis hashes holding a SKU's
// stock.
func StockKey(sku string) string    { return "stock:" + sku }
func ClaimsKey(sku string) string   { return "claims:" + sku }
func ReleasedKey(sku string) string { return "released:" + sku }

// ReconcileLock is the Postgres advisory lock a reconciliation pass holds,
// and anything that empties the stores under it.
const ReconcileLock int64 = 0x6e6f2d6f76657273

// RedisLua keeps stock in Redis and orders in Postgres.
type RedisLua struct {
	pool     *pgxpool.Pool
	rdb      *redis.Client
	counters *Counters
}

func NewRedisLua(pool *pgxpool.Pool, rdb *redis.Client, counters *Counters) *RedisLua {
	return &RedisLua{pool: pool, rdb: rdb, counters: counters}
}

func (r *RedisLua) Name() string { return "redis" }

func (r *RedisLua) Available(ctx context.Context, sku string) (int64, error) {
	available, err := r.rdb.HGet(ctx, StockKey(sku), "available").Int64()
	if errors.Is(err, redis.Nil) {
		return 0, ErrUnknownSKU
	}
	return available, err
}

func (r *RedisLua) Claim(ctx context.Context, sku, idempotencyKey string, record RecordFunc) (Claim, error) {
	r.counters.Attempts.Add(1)
	version, err := claimScript.Run(ctx, r.rdb, []string{StockKey(sku), ClaimsKey(sku)}, idempotencyKey).Int64()
	if err != nil {
		return Claim{}, err
	}
	switch version {
	case -1:
		// The script answers -1 only after reading available <= 0.
		return Claim{}, soldOut(0)
	case -2:
		return Claim{}, ErrUnknownSKU
	}
	claim := Claim{SKU: sku, StockVersion: version, Attempts: 1}

	// Second write, no shared transaction with the first. If this process
	// dies or Postgres refuses the insert here, Redis has already given the
	// unit away and no order will ever point at it: stock vanishes. The
	// no-stuck-stock invariant is the one that sees it.
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return Claim{}, err
	}
	defer tx.Rollback(ctx)
	if err := record(ctx, tx, claim); err != nil {
		return Claim{}, fmt.Errorf("record claim: %w", err)
	}
	return claim, tx.Commit(ctx)
}

// Release runs before the caller commits tx. If the commit then fails, the
// reservation is still 'reserved' and will be released again, which the
// script turns into a no-op.
func (r *RedisLua) Release(ctx context.Context, _ pgx.Tx, sku string, _ int, idempotencyKey string) error {
	return releaseScript.Run(ctx, r.rdb, []string{StockKey(sku), ClaimsKey(sku), ReleasedKey(sku)}, idempotencyKey).Err()
}

// Claims returns every unit Redis has handed out for sku, by idempotency
// key, with the stock version each claim installed.
func (r *RedisLua) Claims(ctx context.Context, sku string) (map[string]int64, error) {
	raw, err := r.rdb.HGetAll(ctx, ClaimsKey(sku)).Result()
	if err != nil {
		return nil, err
	}
	claims := make(map[string]int64, len(raw))
	for key, v := range raw {
		version, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("claim %s: %w", key, err)
		}
		claims[key] = version
	}
	return claims, nil
}
