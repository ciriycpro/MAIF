// Command maif-e2e — сквозной сценарий МАИФ v3 (пакет e2e).
//
//	maif-e2e -kafka 127.0.0.1:9092 -pg postgres://maif@127.0.0.1:5433/postgres -redis 127.0.0.1:6380
package main

import (
	"context"
	"encoding/json"
	"flag"
	"io"
	"log"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/ciriycpro/maif/e2e"
)

func main() {
	kafka := flag.String("kafka", "127.0.0.1:9092", "Kafka brokers (comma-separated)")
	pg := flag.String("pg", "postgres://maif:maif@127.0.0.1:5432/maif?sslmode=disable", "PostgreSQL DSN")
	redis := flag.String("redis", "127.0.0.1:6379", "Redis address")
	neo := flag.String("neo4j", "", "Neo4j URI (empty — in-memory mock), e.g. neo4j://127.0.0.1:7687")
	neoUser := flag.String("neo4j-user", "neo4j", "Neo4j user")
	neoPass := flag.String("neo4j-password", os.Getenv("MAIF_NEO4J_PASSWORD"), "Neo4j password")
	mongo := flag.String("mongo", "", "MongoDB URI (empty — in-memory mock), e.g. mongodb://127.0.0.1:27017/?replicaSet=rs0")
	flag.Parse()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	rep, err := e2e.Run(ctx, e2e.Config{KafkaBrokers: strings.Split(*kafka, ","), PostgresDSN: *pg, RedisAddr: *redis,
		Neo4jURI: *neo, Neo4jUser: *neoUser, Neo4jPassword: *neoPass, MongoURI: *mongo})
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(rep)
	if err != nil {
		log.Fatal(err)
	}
}
