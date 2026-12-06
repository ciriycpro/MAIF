package neo4j

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/ciriycpro/maif/state"
	"github.com/ciriycpro/maif/state/statetest"
)

func TestNeo4j_Contract(t *testing.T) {
	uri := os.Getenv("MAIF_NEO4J_URI")
	if uri == "" {
		t.Skip("MAIF_NEO4J_URI not set")
	}
	ctx := context.Background()
	s, err := New(ctx, uri, os.Getenv("MAIF_NEO4J_USER"), os.Getenv("MAIF_NEO4J_PASSWORD"), "neo4j")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(ctx)
	// Watch в Neo4j Community нет (ErrNotSupported)
	statetest.Run(t, s, statetest.Options{Watch: false, TxReadOwn: true, TxIsolation: true})
	if _, err := s.Watch(ctx, ""); err != state.ErrNotSupported {
		t.Fatalf("Watch: %v", err)
	}
	p := fmt.Sprintf("g%d:", time.Now().UnixNano())
	_ = s.Save(ctx, p+"agent:pump-1", map[string]any{"type": "executor"})
	_ = s.Save(ctx, p+"task:T-1", map[string]any{"status": "awarded"})
	if err := s.Relate(ctx, p+"agent:pump-1", "ASSIGNED", p+"task:T-1"); err != nil {
		t.Fatal(err)
	}
	r, err := s.read(ctx, `MATCH (a:MaifState {key:$a})-[:ASSIGNED]->(t:MaifState) RETURN t.key AS k`, map[string]any{"a": p + "agent:pump-1"})
	if err != nil || len(r.Records) != 1 {
		t.Fatalf("relationship query %v %v", r, err)
	}
	if err := s.Relate(ctx, p+"a", "bad rel; DROP", p+"b"); err == nil {
		t.Fatal("cypher injection in relationship type accepted")
	}
	keys, _ := s.List(ctx, p+"*")
	for _, k := range keys {
		_ = s.Delete(ctx, k)
	}
}
