package nats

import (
	"context"
	"fmt"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"

	"github.com/ciriycpro/maif/messaging"
	"github.com/ciriycpro/maif/messaging/bustest"
)

// Реальный nats-server (встроенный в процесс теста), JetStream на диске.
func startServer(t *testing.T) string {
	t.Helper()
	ns, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true})
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats not ready")
	}
	t.Cleanup(ns.Shutdown)
	return ns.ClientURL()
}

func TestNATS_Contract(t *testing.T) {
	url := startServer(t)
	mk := func() messaging.MessageBus {
		b, err := New(messaging.BusConfig{Backend: "nats", Brokers: []string{url}, ClientID: "maif-test"})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	bustest.Run(t, mk, bustest.Options{Topic: fmt.Sprintf("maif.test.%d", time.Now().UnixNano())})
	b := mk()
	ctx := context.Background()
	_ = b.Connect(ctx)
	defer b.Disconnect(ctx)
	if n, err := b.GetOffset(ctx, "maif.none", "g"); err == nil {
		t.Fatalf("offset of missing consumer %d", n)
	}
}
