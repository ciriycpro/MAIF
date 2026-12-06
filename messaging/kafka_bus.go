package messaging

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// KafkaBus implements the MessageBus interface using Apache Kafka.
// It provides high-throughput, fault-tolerant messaging with support for:
// - Exactly-once semantics
// - Distributed partitioning
// - Consumer groups
// - Message ordering
// - Backpressure handling
type KafkaBus struct {
	mu sync.RWMutex

	config    BusConfig
	producer  *kafka.Producer
	consumers map[string]*kafka.Consumer // key: topic+consumerGroup

	// МАИФ: управление циклами чтения, чтобы Unsubscribe/Disconnect
	// останавливали горутину до закрытия consumer.
	subs map[string]*kafkaSubscription

	// txMu — МАИФ v3: последовательные транзакции одного продюсера.
	txMu sync.Mutex

	connected bool
	closed    bool

	// Metrics
	metrics *KafkaMetrics

	// Health tracking
	healthMu    sync.RWMutex
	lastHealth  *HealthStatus
	healthCheck time.Time
}

// KafkaMetrics tracks Kafka-specific metrics.
type KafkaMetrics struct {
	// Producer metrics
	MessagesProduced   int64
	BytesProduced      int64
	ProduceErrors      int64
	ProduceLatencyP50  time.Duration
	ProduceLatencyP99  time.Duration

	// Consumer metrics
	MessagesConsumed   int64
	BytesConsumed      int64
	ConsumeErrors      int64
	ConsumeLatencyP50  time.Duration
	ConsumeLatencyP99  time.Duration

	// Connection metrics
	ActiveConsumers    int
	TopicsSubscribed   int
	PartitionsAssigned int

	mu sync.RWMutex
}

// NewKafkaBus creates a new Kafka message bus.
func NewKafkaBus(config BusConfig) (*KafkaBus, error) {
	if config.Backend != "kafka" {
		return nil, fmt.Errorf("invalid backend: expected kafka, got %s", config.Backend)
	}

	return &KafkaBus{
		config:    config,
		consumers: make(map[string]*kafka.Consumer),
		subs:      make(map[string]*kafkaSubscription),
		metrics:   &KafkaMetrics{},
		lastHealth: &HealthStatus{
			Connected: false,
			Brokers:   []string{},
			Topics:    0,
		},
	}, nil
}

// Connect establishes connection to Kafka brokers.
func (kb *KafkaBus) Connect(ctx context.Context) error {
	kb.mu.Lock()
	defer kb.mu.Unlock()

	if kb.connected {
		return fmt.Errorf("already connected")
	}

	// Create producer
	producerConfig := kb.buildProducerConfig()
	producer, err := kafka.NewProducer(producerConfig)
	if err != nil {
		return fmt.Errorf("failed to create producer: %w", err)
	}

	// МАИФ v3: транзакционный продюсер регистрируется у координатора.
	if kb.config.ProducerConfig.TransactionalID != "" {
		if err := producer.InitTransactions(ctx); err != nil {
			producer.Close()
			return fmt.Errorf("init transactions: %w", err)
		}
	}

	kb.producer = producer
	kb.connected = true

	// Start producer event handler
	// МАИФ: producer передаётся параметром, чтобы горутина не читала
	// kb.producer, который обнуляет Disconnect.
	go kb.handleProducerEvents(producer)

	// Update health status
	kb.updateHealth()

	return nil
}

// Disconnect closes connections to Kafka brokers.
func (kb *KafkaBus) Disconnect(ctx context.Context) error {
	kb.mu.Lock()
	defer kb.mu.Unlock()

	if !kb.connected {
		return nil
	}

	// Close all consumers (МАИФ: сначала останавливаем цикл чтения)
	for key, consumer := range kb.consumers {
		kb.stopSubscriptionLocked(key)
		_ = consumer.Close()
		delete(kb.consumers, key)
	}

	// Close producer
	if kb.producer != nil {
		// Flush remaining messages
		kb.producer.Flush(5000) // 5 second timeout
		kb.producer.Close()
		kb.producer = nil
	}

	kb.connected = false
	kb.closed = true
	kb.updateHealth()

	return nil
}

// Publish sends a message to a Kafka topic.
func (kb *KafkaBus) Publish(ctx context.Context, topic string, msg *Message) error {
	kb.mu.RLock()
	if !kb.connected {
		kb.mu.RUnlock()
		return fmt.Errorf("not connected")
	}
	kb.mu.RUnlock()

	startTime := time.Now()

	// Build Kafka message
	kafkaMsg := &kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &topic,
			Partition: msg.Partition,
		},
		Key:   []byte(msg.Key),
		Value: msg.Value,
		Headers: kb.convertHeaders(msg.Headers),
		Timestamp: msg.Timestamp,
	}

	// Send message
	deliveryChan := make(chan kafka.Event, 1)
	err := kb.producer.Produce(kafkaMsg, deliveryChan)
	if err != nil {
		kb.recordProduceError()
		return fmt.Errorf("failed to produce message: %w", err)
	}

	// Wait for delivery report or context cancellation
	select {
	case event := <-deliveryChan:
		m, ok := event.(*kafka.Message)
		if !ok {
			kb.recordProduceError()
			return fmt.Errorf("unexpected delivery event: %v", event)
		}
		if m.TopicPartition.Error != nil {
			kb.recordProduceError()
			return fmt.Errorf("delivery failed: %w", m.TopicPartition.Error)
		}
		// Update metrics
		kb.recordProduceSuccess(len(msg.Value), time.Since(startTime))
		return nil

	case <-ctx.Done():
		return ctx.Err()
	}
}

// PublishBatch sends multiple messages in a single batch.
func (kb *KafkaBus) PublishBatch(ctx context.Context, topic string, messages []*Message) error {
	kb.mu.RLock()
	if !kb.connected {
		kb.mu.RUnlock()
		return fmt.Errorf("not connected")
	}
	kb.mu.RUnlock()

	deliveryChan := make(chan kafka.Event, len(messages))
	startTime := time.Now()

	// Produce all messages
	for _, msg := range messages {
		kafkaMsg := &kafka.Message{
			TopicPartition: kafka.TopicPartition{
				Topic:     &topic,
				Partition: msg.Partition,
			},
			Key:   []byte(msg.Key),
			Value: msg.Value,
			Headers: kb.convertHeaders(msg.Headers),
			Timestamp: msg.Timestamp,
		}

		if err := kb.producer.Produce(kafkaMsg, deliveryChan); err != nil {
			kb.recordProduceError()
			return fmt.Errorf("failed to produce message: %w", err)
		}
	}

	// Wait for all delivery reports
	successCount := 0
	totalBytes := 0
	for i := 0; i < len(messages); i++ {
		select {
		case event := <-deliveryChan:
			m, ok := event.(*kafka.Message)
			if !ok || m.TopicPartition.Error != nil {
				kb.recordProduceError()
			} else {
				successCount++
				totalBytes += len(m.Value)
			}

		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if successCount > 0 {
		kb.recordProduceSuccess(totalBytes, time.Since(startTime))
	}

	if successCount < len(messages) {
		return fmt.Errorf("batch incomplete: %d/%d messages delivered", 
			successCount, len(messages))
	}

	return nil
}

// Subscribe creates a subscription to a Kafka topic.
func (kb *KafkaBus) Subscribe(ctx context.Context, topic string, consumerGroup string) (<-chan *Message, error) {
	kb.mu.Lock()
	defer kb.mu.Unlock()

	if !kb.connected {
		return nil, fmt.Errorf("not connected")
	}

	consumerKey := topic + ":" + consumerGroup

	// Check if already subscribed
	if _, exists := kb.consumers[consumerKey]; exists {
		return nil, fmt.Errorf("already subscribed to %s with group %s", topic, consumerGroup)
	}

	// Create consumer
	consumerConfig := kb.buildConsumerConfig(consumerGroup)
	consumer, err := kafka.NewConsumer(consumerConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer: %w", err)
	}

	// Subscribe to topic
	if err := consumer.SubscribeTopics([]string{topic}, nil); err != nil {
		consumer.Close()
		return nil, fmt.Errorf("failed to subscribe: %w", err)
	}

	kb.consumers[consumerKey] = consumer
	kb.metrics.mu.Lock()
	kb.metrics.ActiveConsumers++
	kb.metrics.mu.Unlock()

	// Create message channel
	msgChan := make(chan *Message, 100)

	// Start consumer loop
	sub := &kafkaSubscription{stop: make(chan struct{}), done: make(chan struct{})}
	kb.subs[consumerKey] = sub
	go func() {
		defer close(sub.done)
		kb.consumeMessages(ctx, consumer, msgChan, sub.stop)
	}()

	return msgChan, nil
}

// Unsubscribe removes a subscription.
func (kb *KafkaBus) Unsubscribe(ctx context.Context, topic string, consumerGroup string) error {
	kb.mu.Lock()
	defer kb.mu.Unlock()

	consumerKey := topic + ":" + consumerGroup

	consumer, exists := kb.consumers[consumerKey]
	if !exists {
		return fmt.Errorf("not subscribed to %s with group %s", topic, consumerGroup)
	}

	kb.stopSubscriptionLocked(consumerKey)
	delete(kb.consumers, consumerKey)
	kb.metrics.mu.Lock()
	kb.metrics.ActiveConsumers--
	kb.metrics.mu.Unlock()

	if err := consumer.Close(); err != nil {
		return fmt.Errorf("failed to close consumer: %w", err)
	}

	return nil
}

// CreateTopic creates a new Kafka topic.
// МАИФ: брокеру передаются только заданные параметры TopicConfig.
func (kb *KafkaBus) CreateTopic(ctx context.Context, topic string, config TopicConfig) error {
	producer, err := kb.connectedProducer()
	if err != nil {
		return err
	}
	adminClient, err := kafka.NewAdminClientFromProducer(producer)
	if err != nil {
		return fmt.Errorf("failed to create admin client: %w", err)
	}
	defer adminClient.Close()

	topicSpec := kafka.TopicSpecification{
		Topic:             topic,
		NumPartitions:     int(config.Partitions),
		ReplicationFactor: int(config.ReplicationFactor),
		Config:            topicConfigMap(config),
	}
	if topicSpec.NumPartitions <= 0 {
		topicSpec.NumPartitions = 1
	}
	if topicSpec.ReplicationFactor <= 0 {
		topicSpec.ReplicationFactor = 1
	}

	results, err := adminClient.CreateTopics(ctx, []kafka.TopicSpecification{topicSpec})
	if err != nil {
		return fmt.Errorf("failed to create topic: %w", err)
	}

	if results[0].Error.Code() != kafka.ErrNoError {
		return fmt.Errorf("topic creation failed: %s", results[0].Error.String())
	}

	return nil
}

// topicConfigMap переводит заданные (ненулевые) поля TopicConfig в свойства топика.
func topicConfigMap(config TopicConfig) map[string]string {
	m := map[string]string{}
	if config.RetentionMs != 0 {
		m["retention.ms"] = fmt.Sprintf("%d", config.RetentionMs)
	}
	if config.CleanupPolicy != "" {
		m["cleanup.policy"] = config.CleanupPolicy
	}
	if config.MinInSyncReplicas > 0 {
		m["min.insync.replicas"] = fmt.Sprintf("%d", config.MinInSyncReplicas)
	}
	if config.Compression != "" {
		m["compression.type"] = config.Compression
	}
	if config.MaxMessageBytes > 0 {
		m["max.message.bytes"] = fmt.Sprintf("%d", config.MaxMessageBytes)
	}
	for k, v := range config.CustomConfig {
		m[k] = v
	}
	return m
}

// DeleteTopic removes a Kafka topic.
func (kb *KafkaBus) DeleteTopic(ctx context.Context, topic string) error {
	producer, err := kb.connectedProducer()
	if err != nil {
		return err
	}
	adminClient, err := kafka.NewAdminClientFromProducer(producer)
	if err != nil {
		return fmt.Errorf("failed to create admin client: %w", err)
	}
	defer adminClient.Close()

	results, err := adminClient.DeleteTopics(ctx, []string{topic})
	if err != nil {
		return fmt.Errorf("failed to delete topic: %w", err)
	}

	if results[0].Error.Code() != kafka.ErrNoError {
		return fmt.Errorf("topic deletion failed: %s", results[0].Error.String())
	}

	return nil
}

// TopicExists checks if a topic exists.
// МАИФ: брокер возвращает в метаданных и несуществующий топик (с кодом
// ошибки UNKNOWN_TOPIC_OR_PART) — такой топик считается отсутствующим.
func (kb *KafkaBus) TopicExists(ctx context.Context, topic string) (bool, error) {
	producer, err := kb.connectedProducer()
	if err != nil {
		return false, err
	}
	metadata, err := producer.GetMetadata(&topic, false, timeoutMs(ctx, 5000))
	if err != nil {
		return false, err
	}

	md, exists := metadata.Topics[topic]
	if !exists {
		return false, nil
	}
	switch md.Error.Code() {
	case kafka.ErrNoError:
		return true, nil
	case kafka.ErrUnknownTopicOrPart, kafka.ErrUnknownTopic:
		return false, nil
	default:
		return false, md.Error
	}
}

// GetOffset returns the current offset for a consumer group.
// МАИФ: реализация — запрос
// зафиксированных смещений группы через AdminClient; результат — сумма
// зафиксированных смещений по всем партициям топика (для лага используется
// вместе с high watermark). Если смещений нет — kafka.OffsetInvalid (-1001).
func (kb *KafkaBus) GetOffset(ctx context.Context, topic string, consumerGroup string) (int64, error) {
	producer, err := kb.connectedProducer()
	if err != nil {
		return 0, err
	}
	adminClient, err := kafka.NewAdminClientFromProducer(producer)
	if err != nil {
		return 0, fmt.Errorf("failed to create admin client: %w", err)
	}
	defer adminClient.Close()

	res, err := adminClient.ListConsumerGroupOffsets(ctx,
		[]kafka.ConsumerGroupTopicPartitions{{Group: consumerGroup}})
	if err != nil {
		return 0, fmt.Errorf("list consumer group offsets: %w", err)
	}
	var total int64
	found := false
	for _, g := range res.ConsumerGroupsTopicPartitions {
		for _, tp := range g.Partitions {
			if tp.Topic == nil || *tp.Topic != topic {
				continue
			}
			if tp.Error != nil {
				return 0, tp.Error
			}
			if tp.Offset >= 0 {
				total += int64(tp.Offset)
				found = true
			}
		}
	}
	if !found {
		return int64(kafka.OffsetInvalid), nil
	}
	return total, nil
}

// Commit commits the offset for a consumer group.
// МАИФ: интерфейс не передаёт номер партиции, поэтому коммит возможен,
// только если consumer'у назначена ровно одна партиция этого топика;
// иначе — явная ошибка.
func (kb *KafkaBus) Commit(ctx context.Context, topic string, consumerGroup string, offset int64) error {
	consumerKey := topic + ":" + consumerGroup

	kb.mu.RLock()
	consumer, exists := kb.consumers[consumerKey]
	kb.mu.RUnlock()

	if !exists {
		return fmt.Errorf("consumer not found")
	}

	assigned, err := consumer.Assignment()
	if err != nil {
		return fmt.Errorf("get assignment: %w", err)
	}
	var parts []kafka.TopicPartition
	for _, tp := range assigned {
		if tp.Topic != nil && *tp.Topic == topic {
			parts = append(parts, tp)
		}
	}
	if len(parts) != 1 {
		return fmt.Errorf("commit is ambiguous: %d partitions of %s assigned (interface carries no partition)", len(parts), topic)
	}

	topicPartition := kafka.TopicPartition{
		Topic:     &topic,
		Partition: parts[0].Partition,
		Offset:    kafka.Offset(offset),
	}

	_, err = consumer.CommitOffsets([]kafka.TopicPartition{topicPartition})
	return err
}

// Health returns the health status.
func (kb *KafkaBus) Health(ctx context.Context) (*HealthStatus, error) {
	kb.healthMu.RLock()
	defer kb.healthMu.RUnlock()

	// Clone health status
	health := *kb.lastHealth
	health.Brokers = append([]string(nil), kb.lastHealth.Brokers...)
	return &health, nil
}

// Helper methods

// МАИФ: в ConfigMap передаются только заданные поля и только в типах,
// которые принимает librdkafka (string/bool/int/ConfigMap).
func (kb *KafkaBus) buildProducerConfig() *kafka.ConfigMap {
	pc := kb.config.ProducerConfig
	config := &kafka.ConfigMap{
		"bootstrap.servers": kb.joinBrokers(),
		"acks":              int(pc.Acks), // 0 = без подтверждения, 1 = лидер, -1 = все реплики
	}
	if kb.config.ClientID != "" {
		_ = config.SetKey("client.id", kb.config.ClientID)
	}
	if pc.CompressionType != "" {
		_ = config.SetKey("compression.type", pc.CompressionType)
	}
	if pc.MaxRetries > 0 {
		_ = config.SetKey("retries", pc.MaxRetries)
	}
	if pc.RetryBackoff > 0 {
		_ = config.SetKey("retry.backoff.ms", int(pc.RetryBackoff.Milliseconds()))
	}
	if pc.BatchSize > 0 {
		_ = config.SetKey("batch.size", pc.BatchSize)
	}
	if pc.LingerMs > 0 {
		_ = config.SetKey("linger.ms", pc.LingerMs)
	}
	if pc.BufferMemory > 0 {
		_ = config.SetKey("queue.buffering.max.kbytes", int(pc.BufferMemory/1024))
	}
	if (pc.TransactionalID != "" || pc.Idempotent) && pc.Acks != -1 {
		// librdkafka: идемпотентность/транзакции требуют acks=all
		_ = config.SetKey("acks", -1)
	}
	if pc.TransactionalID != "" {
		_ = config.SetKey("transactional.id", pc.TransactionalID)
		_ = config.SetKey("enable.idempotence", true)
	} else if pc.Idempotent {
		_ = config.SetKey("enable.idempotence", true)
	} else {
		_ = config.SetKey("max.in.flight", 10000)
	}

	return config
}

// МАИФ: свойства "max.poll.records" в librdkafka нет (это параметр
// Java-клиента), поэтому ConsumerConfig.MaxPollRecords не передаётся;
// FetchMin/MaxBytes и IsolationLevel передаются.
func (kb *KafkaBus) buildConsumerConfig(groupID string) *kafka.ConfigMap {
	cc := kb.config.ConsumerConfig
	config := &kafka.ConfigMap{
		"bootstrap.servers":  kb.joinBrokers(),
		"group.id":           groupID,
		"enable.auto.commit": cc.AutoCommit,
	}
	if kb.config.ClientID != "" {
		_ = config.SetKey("client.id", kb.config.ClientID)
	}
	if cc.OffsetReset != "" {
		_ = config.SetKey("auto.offset.reset", cc.OffsetReset)
	}
	if cc.SessionTimeout > 0 {
		_ = config.SetKey("session.timeout.ms", int(cc.SessionTimeout.Milliseconds()))
	}
	if cc.AutoCommit && cc.AutoCommitInterval > 0 {
		_ = config.SetKey("auto.commit.interval.ms", int(cc.AutoCommitInterval.Milliseconds()))
	}
	if cc.FetchMinBytes > 0 {
		_ = config.SetKey("fetch.min.bytes", int(cc.FetchMinBytes))
	}
	if cc.FetchMaxBytes > 0 {
		_ = config.SetKey("fetch.max.bytes", int(cc.FetchMaxBytes))
	}
	if cc.IsolationLevel != "" {
		_ = config.SetKey("isolation.level", cc.IsolationLevel)
	}
	return config
}

func (kb *KafkaBus) joinBrokers() string {
	result := ""
	for i, broker := range kb.config.Brokers {
		if i > 0 {
			result += ","
		}
		result += broker
	}
	return result
}

func (kb *KafkaBus) convertHeaders(headers map[string]string) []kafka.Header {
	result := make([]kafka.Header, 0, len(headers))
	for k, v := range headers {
		result = append(result, kafka.Header{
			Key:   k,
			Value: []byte(v),
		})
	}
	return result
}

// messageReader — то, что нужно циклу чтения от *kafka.Consumer
// (выделено для тестов без брокера).
type messageReader interface {
	ReadMessage(timeout time.Duration) (*kafka.Message, error)
}

// kafkaSubscription управляет циклом чтения одной подписки.
type kafkaSubscription struct {
	stop chan struct{}
	done chan struct{}
}

// stopSubscriptionLocked останавливает цикл чтения и ждёт его выхода
// (вызывающий держит kb.mu).
func (kb *KafkaBus) stopSubscriptionLocked(key string) {
	sub, ok := kb.subs[key]
	if !ok {
		return
	}
	close(sub.stop)
	<-sub.done
	delete(kb.subs, key)
}

// consumeMessages — цикл чтения.
// МАИФ: доставка блокирующая: при заполненном канале цикл ждёт
// получателя (обратное давление на Kafka), выход — по ctx или stop.
// Ошибка, не являющаяся kafka.Error, обрабатывается без приведения типа;
// после Unsubscribe цикл завершается.
func (kb *KafkaBus) consumeMessages(ctx context.Context, consumer messageReader, msgChan chan<- *Message, stop <-chan struct{}) {
	defer close(msgChan)

	for {
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		default:
		}

		msg, err := consumer.ReadMessage(100 * time.Millisecond)
		if err != nil {
			var kerr kafka.Error
			if errors.As(err, &kerr) && kerr.Code() == kafka.ErrTimedOut {
				continue
			}
			kb.recordConsumeError()
			continue
		}

		// Convert to internal message format
		internalMsg := &Message{
			Headers:   kb.extractHeaders(msg.Headers),
			Key:       string(msg.Key),
			Value:     msg.Value,
			Timestamp: msg.Timestamp,
			Partition: msg.TopicPartition.Partition,
			Offset:    int64(msg.TopicPartition.Offset),
		}
		if msg.TopicPartition.Topic != nil {
			internalMsg.Topic = *msg.TopicPartition.Topic
		}

		// Blocking delivery (backpressure), no silent drop.
		select {
		case msgChan <- internalMsg:
			kb.recordConsumeSuccess(len(msg.Value))
		case <-ctx.Done():
			return
		case <-stop:
			return
		}
	}
}

func (kb *KafkaBus) extractHeaders(headers []kafka.Header) map[string]string {
	result := make(map[string]string, len(headers))
	for _, h := range headers {
		result[h.Key] = string(h.Value)
	}
	return result
}

func (kb *KafkaBus) handleProducerEvents(producer *kafka.Producer) {
	for e := range producer.Events() {
		switch e.(type) {
		case *kafka.Message:
			// Delivery report handled in Publish method
		case kafka.Error:
			// Log error
			kb.recordProduceError()
		}
	}
}

// updateHealth обновляет локальный статус (без сетевого запроса).
func (kb *KafkaBus) updateHealth() {
	kb.healthMu.Lock()
	defer kb.healthMu.Unlock()
	kb.healthCheck = time.Now()
	kb.lastHealth = &HealthStatus{
		Connected: kb.connected,
		Brokers:   append([]string(nil), kb.config.Brokers...),
		Topics:    len(kb.consumers),
		LastCheck: kb.healthCheck,
	}
}

// connectedProducer возвращает producer или ошибку, если шина не подключена
// (admin-операции до Connect получают ошибку).
func (kb *KafkaBus) connectedProducer() (*kafka.Producer, error) {
	kb.mu.RLock()
	defer kb.mu.RUnlock()
	if !kb.connected || kb.producer == nil {
		return nil, fmt.Errorf("not connected")
	}
	return kb.producer, nil
}

// timeoutMs — оставшееся время контекста в мс (или def).
func timeoutMs(ctx context.Context, def int) int {
	if d, ok := ctx.Deadline(); ok {
		if ms := int(time.Until(d).Milliseconds()); ms > 0 {
			return ms
		}
		return 1
	}
	return def
}

func (kb *KafkaBus) recordProduceSuccess(bytes int, latency time.Duration) {
	kb.metrics.mu.Lock()
	defer kb.metrics.mu.Unlock()

	kb.metrics.MessagesProduced++
	kb.metrics.BytesProduced += int64(bytes)
	// Update latency percentiles (simplified)
	kb.metrics.ProduceLatencyP50 = latency
}

func (kb *KafkaBus) recordProduceError() {
	kb.metrics.mu.Lock()
	defer kb.metrics.mu.Unlock()

	kb.metrics.ProduceErrors++
}

func (kb *KafkaBus) recordConsumeSuccess(bytes int) {
	kb.metrics.mu.Lock()
	defer kb.metrics.mu.Unlock()

	kb.metrics.MessagesConsumed++
	kb.metrics.BytesConsumed += int64(bytes)
}

func (kb *KafkaBus) recordConsumeError() {
	kb.metrics.mu.Lock()
	defer kb.metrics.mu.Unlock()

	kb.metrics.ConsumeErrors++
}
