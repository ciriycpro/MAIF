// Package statetest — общий набор проверок state.StateManager (контракт
// интерфейса депоната) для всех бэкендов МАИФ.
package statetest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ciriycpro/maif/state"
)

// Options — что бэкенд поддерживает.
type Options struct {
	Watch         bool
	TxReadOwn     bool // Load в транзакции видит свои записи
	TxIsolation   bool // записи транзакции не видны снаружи до Commit
	Prefix        string
}

// Run — контрактные проверки.
func Run(t *testing.T, sm state.StateManager, o Options) {
	ctx := context.Background()
	p := o.Prefix + fmt.Sprintf("t%d:", time.Now().UnixNano())
	var events <-chan state.StateEvent
	wctx, wcancel := context.WithCancel(ctx)
	defer wcancel()
	if o.Watch {
		var err error
		if events, err = sm.Watch(wctx, p+"*"); err != nil {
			t.Fatal(err)
		}
	}
	val := map[string]any{"pressure": 12.5, "mode": "auto", "tags": []any{"a", "b"}}
	if err := sm.Save(ctx, p+"pump1", val); err != nil {
		t.Fatal(err)
	}
	got, err := sm.Load(ctx, p+"pump1")
	if err != nil {
		t.Fatal(err)
	}
	m, ok := got.(map[string]any)
	if !ok || m["pressure"] != 12.5 || m["mode"] != "auto" {
		t.Fatalf("Load %#v", got)
	}
	if _, err := sm.Load(ctx, p+"missing"); !errors.Is(err, state.ErrStateNotFound) {
		t.Fatalf("missing key: %v", err)
	}
	if ok, _ := sm.Exists(ctx, p+"pump1"); !ok {
		t.Fatal("Exists false")
	}
	_ = sm.Save(ctx, p+"pump2", 7.0)
	_ = sm.Save(ctx, p+"gas1", "x")
	keys, err := sm.List(ctx, p+"pump*")
	if err != nil || len(keys) != 2 {
		t.Fatalf("List %v %v", keys, err)
	}
	// транзакция: commit
	tx, err := sm.Transaction(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = tx.Save(ctx, p+"tx1", 1.0)
	_ = tx.Delete(ctx, p+"gas1")
	if o.TxReadOwn {
		if v, err := tx.Load(ctx, p+"tx1"); err != nil || v != 1.0 {
			t.Fatalf("tx read own %v %v", v, err)
		}
	}
	if o.TxIsolation {
		if ok, _ := sm.Exists(ctx, p+"tx1"); ok {
			t.Fatal("uncommitted write visible")
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if ok, _ := sm.Exists(ctx, p+"tx1"); !ok {
		t.Fatal("committed write missing")
	}
	if ok, _ := sm.Exists(ctx, p+"gas1"); ok {
		t.Fatal("committed delete not applied")
	}
	// транзакция: rollback
	tx2, _ := sm.Transaction(ctx)
	_ = tx2.Save(ctx, p+"tx2", 2.0)
	if err := tx2.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if ok, _ := sm.Exists(ctx, p+"tx2"); ok {
		t.Fatal("rolled back write visible")
	}
	if err := sm.Delete(ctx, p+"pump2"); err != nil {
		t.Fatal(err)
	}
	if h, err := sm.Health(ctx); err != nil || !h.Healthy {
		t.Fatalf("health %+v %v", h, err)
	}
	if !o.Watch {
		return
	}
	want := map[string]bool{p + "pump1": false, p + "tx1": false}
	deadline := time.After(5 * time.Second)
	sawDelete := false
	for !(want[p+"pump1"] && want[p+"tx1"] && sawDelete) {
		select {
		case ev := <-events:
			if _, ok := want[ev.Key]; ok && ev.Type != "deleted" {
				want[ev.Key] = true
			}
			if ev.Type == "deleted" && ev.Key == p+"pump2" {
				sawDelete = true
			}
			if ev.Key == p+"tx2" {
				t.Fatal("event for rolled back write")
			}
		case <-deadline:
			t.Fatalf("watch events missing: %v delete=%v", want, sawDelete)
		}
	}
}
