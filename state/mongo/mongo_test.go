package mongo

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/ciriycpro/maif/state/statetest"
)

func TestMongo_Contract(t *testing.T) {
	uri := os.Getenv("MAIF_MONGO_URI")
	if uri == "" {
		t.Skip("MAIF_MONGO_URI not set")
	}
	ctx := context.Background()
	s, err := New(ctx, uri, "maif_test", fmt.Sprintf("state_%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(ctx)
	defer s.coll.Drop(ctx)
	// транзакции сессии и change streams — replica set
	statetest.Run(t, s, statetest.Options{Watch: true, TxReadOwn: false, TxIsolation: true})
	for _, v := range []interface{}{7.0, "x", true, []interface{}{1.0, "a"}, map[string]interface{}{"n": map[string]interface{}{"k": 1.0}}} {
		_ = s.Save(ctx, "scalar", v)
		got, err := s.Load(ctx, "scalar")
		if err != nil || fmt.Sprint(got) != fmt.Sprint(v) {
			t.Fatalf("round trip %#v → %#v (%v)", v, got, err)
		}
	}
}
