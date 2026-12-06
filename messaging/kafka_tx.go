package messaging

// МАИФ v3: транзакции Kafka (exactly-once для публикации): транзакционный
// продюсер (ProducerConfig.TransactionalID) + потребители с
// ConsumerConfig.IsolationLevel = "read_committed" видят только
// зафиксированные транзакции.

import (
	"context"
	"errors"
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// KafkaTx — открытая транзакция: публикации внутри неё видны
// read_committed-потребителям только после фиксации.
type KafkaTx struct {
	kb      *KafkaBus
	pending []chan kafka.Event
}

// Publish — отправка в транзакции (подтверждение доставки — при фиксации).
func (tx *KafkaTx) Publish(topic string, msg *Message) error {
	dc := make(chan kafka.Event, 1)
	km := &kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Key:            []byte(msg.Key), Value: msg.Value, Headers: tx.kb.convertHeaders(msg.Headers),
	}
	if msg.Partition >= 0 && msg.Partition != kafka.PartitionAny {
		km.TopicPartition.Partition = msg.Partition
	}
	if err := tx.kb.producer.Produce(km, dc); err != nil {
		return err
	}
	tx.pending = append(tx.pending, dc)
	return nil
}

// Flush ждёт подтверждения брокером всех отправок транзакции (сообщения
// записаны в лог, но не зафиксированы: read_committed их не видит до
// CommitTransaction, а после AbortTransaction — никогда).
func (tx *KafkaTx) Flush(ctx context.Context) error {
	for _, dc := range tx.pending {
		select {
		case ev := <-dc:
			if m, ok := ev.(*kafka.Message); !ok || m.TopicPartition.Error != nil {
				return fmt.Errorf("delivery failed in transaction: %v", ev)
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	tx.pending = nil
	return nil
}

// Transact исполняет fn в транзакции Kafka: nil — фиксация (после
// подтверждения всех отправок), ошибка — откат (AbortTransaction).
// Транзакции одного KafkaBus выполняются последовательно.
func (kb *KafkaBus) Transact(ctx context.Context, fn func(tx *KafkaTx) error) error {
	producer, err := kb.connectedProducer()
	if err != nil {
		return err
	}
	if kb.config.ProducerConfig.TransactionalID == "" {
		return errors.New("kafka: ProducerConfig.TransactionalID is not set")
	}
	kb.txMu.Lock()
	defer kb.txMu.Unlock()
	if err := producer.BeginTransaction(); err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	tx := &KafkaTx{kb: kb}
	abort := func(cause error) error {
		if aerr := producer.AbortTransaction(context.WithoutCancel(ctx)); aerr != nil {
			return errors.Join(cause, fmt.Errorf("abort transaction: %w", aerr))
		}
		return cause
	}
	if err := fn(tx); err != nil {
		return abort(err)
	}
	if err := tx.Flush(ctx); err != nil {
		return abort(err)
	}
	if err := producer.CommitTransaction(ctx); err != nil {
		return abort(fmt.Errorf("commit transaction: %w", err))
	}
	return nil
}
