# source scripts/test-env.sh — переменные интеграционных тестов для сервисов docker-compose.yml.
export MAIF_KAFKA_BROKERS=localhost:9092
export MAIF_FLINK_KAFKA_BROKERS=kafka:29092
export MAIF_PG_DSN='postgres://maif:maif@localhost:5432/maif?sslmode=disable'
export MAIF_REDIS_ADDR=localhost:6379
export MAIF_AMQP_URL='amqp://guest:guest@localhost:5672/'
export MAIF_MONGO_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true'
export MAIF_NEO4J_URI=neo4j://localhost:7687 MAIF_NEO4J_USER=neo4j MAIF_NEO4J_PASSWORD=maif-test-pass
export MAIF_FLINK_JM=http://localhost:8081 MAIF_FLINK_GW=http://localhost:8083
export MAIF_JAEGER_OTLP=localhost:4317 MAIF_JAEGER_QUERY=http://localhost:16686
export MAIF_TEMPO_OTLP_HTTP=http://localhost:14318 MAIF_TEMPO_QUERY=http://localhost:3200
export MAIF_ZIPKIN_URL=http://localhost:9412
export MAIF_KIE_URL=http://localhost:8080/kie-server MAIF_KIE_USER=kieserver MAIF_KIE_PASSWORD='kieserver1!'
