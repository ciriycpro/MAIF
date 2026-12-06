package redis

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/ciriycpro/maif/state/statetest"
)

func TestRedis_Contract(t *testing.T) {
	addr := os.Getenv("MAIF_REDIS_ADDR")
	if addr == "" {
		t.Skip("MAIF_REDIS_ADDR not set")
	}
	ctx := context.Background()
	s, err := New(ctx, Config{Addr: addr, Prefix: fmt.Sprintf("maif:test:%d:", time.Now().UnixNano()), TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(ctx)
	// MULTI/EXEC: чтение своих записей внутри транзакции невозможно
	statetest.Run(t, s, statetest.Options{Watch: true, TxReadOwn: false, TxIsolation: true})
	_ = s.Save(ctx, "ttl", 1.0)
	if d := s.Client().TTL(ctx, s.prefix+"ttl").Val(); d <= 0 || d > time.Minute {
		t.Fatalf("ttl %v", d)
	}
}
