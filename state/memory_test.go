package state_test

import (
	"context"
	"testing"

	"github.com/ciriycpro/maif/state"
	"github.com/ciriycpro/maif/state/statetest"
)

func TestMemory_Contract(t *testing.T) {
	statetest.Run(t, state.NewMemory("memory"), statetest.Options{Watch: true, TxReadOwn: true, TxIsolation: true})
}

type failing struct{ *state.Memory }

func (f failing) Save(ctx context.Context, k string, v interface{}) error { return context.DeadlineExceeded }

func TestMultiBackend_WriteThroughCacheAside(t *testing.T) {
	ctx := context.Background()
	primary, cache := state.NewMemory("pg-mock"), state.NewMemory("redis-mock")
	mb, err := state.NewMultiBackendManager(state.MultiBackendConfig{Primary: primary, Cache: cache,
		Graph: state.NewMemory("neo4j-mock"), Document: state.NewMemory("mongo-mock"), Strategy: state.StrategyWriteThrough})
	if err != nil {
		t.Fatal(err)
	}
	statetest.Run(t, mb, statetest.Options{Watch: true, TxReadOwn: true, TxIsolation: true})
	_ = mb.Save(ctx, "k", 1.0)
	if v, _ := cache.Load(ctx, "k"); v != 1.0 {
		t.Fatal("write-through: cache not written")
	}
	_ = primary.Save(ctx, "k", 2.0) // обход менеджера: кеш устарел
	if v, _ := mb.Load(ctx, "k"); v != 1.0 {
		t.Fatal("read must come from cache")
	}
	_ = cache.Delete(ctx, "k")
	if v, _ := mb.Load(ctx, "k"); v != 2.0 {
		t.Fatal("cache miss must read primary")
	}
	if v, _ := cache.Load(ctx, "k"); v != 2.0 {
		t.Fatal("cache not populated on miss")
	}
	ca, _ := state.NewMultiBackendManager(state.MultiBackendConfig{Primary: primary, Cache: cache, Strategy: state.StrategyCacheAside})
	_ = ca.Save(ctx, "k", 3.0)
	if ok, _ := cache.Exists(ctx, "k"); ok {
		t.Fatal("cache-aside must invalidate")
	}
	bad, _ := state.NewMultiBackendManager(state.MultiBackendConfig{Primary: primary, Cache: failing{state.NewMemory("x")}, Strategy: state.StrategyWriteThrough})
	if err := bad.Save(ctx, "k2", 1.0); err == nil {
		t.Fatal("cache failure not reported")
	}
	if mb.Graph() == nil || mb.Document() == nil || mb.Strategy() != "write-through" {
		t.Fatal("accessors")
	}
	if _, err := state.NewMultiBackendManager(state.MultiBackendConfig{Primary: primary, Strategy: state.StrategyWriteBehind}); err == nil {
		t.Fatal("unsupported strategy accepted")
	}
}
