package messaging_test

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ciriycpro/maif/messaging"
	"github.com/ciriycpro/maif/messaging/bustest"
)

// Контракт MessageBus на реальном брокере Kafka (тот же набор, что для RabbitMQ/NATS).
func TestKafka_Contract(t *testing.T) {
	brokers := os.Getenv("MAIF_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("MAIF_KAFKA_BROKERS not set")
	}
	cfg := messaging.BusConfig{Backend: "kafka", Brokers: strings.Split(brokers, ","), ClientID: "maif-contract",
		ConsumerConfig: messaging.ConsumerConfig{OffsetReset: "earliest", SessionTimeout: 10 * time.Second}}
	mk := func() messaging.MessageBus { kb, _ := messaging.NewKafkaBus(cfg); return kb }
	bustest.Run(t, mk, bustest.Options{Topic: fmt.Sprintf("maif-contract-%d", time.Now().UnixNano()), CommitNext: true, Settle: 3 * time.Second})
}
