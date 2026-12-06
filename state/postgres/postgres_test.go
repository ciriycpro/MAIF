package postgres

import (
	"context"
	"os"
	"testing"

	"github.com/ciriycpro/maif/state"
	redisstore "github.com/ciriycpro/maif/state/redis"
	"github.com/ciriycpro/maif/state/statetest"
)

func TestPostgres_Contract(t *testing.T) {
	dsn := os.Getenv("MAIF_PG_DSN")
	if dsn == "" {
		t.Skip("MAIF_PG_DSN not set")
	}
	ctx := context.Background()
	s, err := New(ctx, dsn, "maif_state_test")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(ctx)
	defer s.DropTable(ctx)
	statetest.Run(t, s, statetest.Options{Watch: true, TxReadOwn: true, TxIsolation: true})
}

// PostgreSQL (Primary) + Redis (Cache, write-through) — реальные серверы.
func TestMultiBackend_PostgresRedis(t *testing.T) {
	dsn, raddr := os.Getenv("MAIF_PG_DSN"), os.Getenv("MAIF_REDIS_ADDR")
	if dsn == "" || raddr == "" {
		t.Skip("MAIF_PG_DSN / MAIF_REDIS_ADDR not set")
	}
	ctx := context.Background()
	pg, err := New(ctx, dsn, "maif_state_mb")
	if err != nil {
		t.Fatal(err)
	}
	defer pg.DropTable(ctx)
	rc, err := redisstore.New(ctx, redisstore.Config{Addr: raddr, Prefix: "maif:mb:"})
	if err != nil {
		t.Fatal(err)
	}
	mb, err := state.NewMultiBackendManager(state.MultiBackendConfig{Primary: pg, Cache: rc,
		Graph: state.NewMemory("neo4j-mock"), Document: state.NewMemory("mongo-mock"), Strategy: state.StrategyWriteThrough})
	if err != nil {
		t.Fatal(err)
	}
	defer mb.Close(ctx)
	statetest.Run(t, mb, statetest.Options{Watch: true, TxReadOwn: true, TxIsolation: true})
	_ = mb.Save(ctx, "agent:a1", map[string]any{"load": 2.0})
	if v, err := rc.Load(ctx, "agent:a1"); err != nil || v.(map[string]any)["load"] != 2.0 {
		t.Fatalf("redis cache not written through: %v %v", v, err)
	}
	if v, err := pg.Load(ctx, "agent:a1"); err != nil || v.(map[string]any)["load"] != 2.0 {
		t.Fatalf("postgres primary: %v %v", v, err)
	}
}
