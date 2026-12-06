package rabbitmq

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/ciriycpro/maif/messaging"
	"github.com/ciriycpro/maif/messaging/bustest"
)

func TestRabbitMQ_Contract(t *testing.T) {
	url := os.Getenv("MAIF_AMQP_URL")
	if url == "" {
		t.Skip("MAIF_AMQP_URL not set")
	}
	mk := func() messaging.MessageBus {
		b, err := New(messaging.BusConfig{Backend: "rabbitmq", Brokers: []string{url}, ClientID: "maif-test"})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	bustest.Run(t, mk, bustest.Options{Topic: fmt.Sprintf("maif.test.%d", time.Now().UnixNano())})
}
