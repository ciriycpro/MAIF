package e2e

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

func TestEndToEnd(t *testing.T) {
	kb, pg, rd := os.Getenv("MAIF_KAFKA_BROKERS"), os.Getenv("MAIF_PG_DSN"), os.Getenv("MAIF_REDIS_ADDR")
	if kb == "" || pg == "" || rd == "" {
		t.Skip("MAIF_KAFKA_BROKERS / MAIF_PG_DSN / MAIF_REDIS_ADDR not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	rep, err := Run(ctx, Config{KafkaBrokers: strings.Split(kb, ","), PostgresDSN: pg, RedisAddr: rd,
		Neo4jURI: os.Getenv("MAIF_NEO4J_URI"), Neo4jUser: os.Getenv("MAIF_NEO4J_USER"), Neo4jPassword: os.Getenv("MAIF_NEO4J_PASSWORD"),
		MongoURI: os.Getenv("MAIF_MONGO_URI")})
	b, _ := json.MarshalIndent(rep, "", "  ")
	t.Logf("report:\n%s", b)
	if err != nil {
		t.Fatal(err)
	}
	check := func(ok bool, what string) {
		if !ok {
			t.Errorf("e2e: %s", what)
		}
	}
	check(len(rep.DiscoveredAgents) == 4, "4 agents discovered by AgentCard")
	check(rep.PolicyAllowed, "OPA policy allowed")
	check(rep.Winner == "pump-agent-2" && rep.WinningAmount == 11, "cheapest executor wins")
	check(len(rep.Bids) == 3, "3 bids over A2A")
	check(rep.TenderMs < 200, "tender under 200 ms")
	check(rep.MCPCalls["maif.bid.estimate"] == 3 && rep.MCPCalls["maif.inference.complete"] == 3, "MCP tools called by every bidder")
	check(rep.InferenceCalls == 3, "inference port called")
	check(strings.Join(rep.HITLStates, ",") == "TASK_STATE_INPUT_REQUIRED,TASK_STATE_COMPLETED", "HITL over A2A input-required → completed")
	check(strings.Join(rep.KafkaEvents, ",") == "tender_awarded,assignment_approved", "transactional events visible to read_committed")
	check(rep.StatePrimary["winner"] == "pump-agent-2" && rep.StateCache["winner"] == "pump-agent-2", "state in PostgreSQL and Redis")
	spans := strings.Join(rep.Spans, ",")
	for _, s := range []string{"agent.planner.tender", "a2a.discover", "rules.opa.setpoint", "auction.coordinate", "a2a.hitl.approval", "kafka.transaction", "state.save"} {
		check(strings.Contains(spans, s), "span "+s)
	}
	check(rep.Metrics[`maif_auction_tenders_total{status="awarded"}`] == "1", "prometheus tender metric")
	check(rep.Document["TaskID"] == "T-E2E-1", "agreement document stored")
	if os.Getenv("MAIF_NEO4J_URI") != "" {
		check(rep.GraphBackend == "neo4j" && rep.GraphRelation != "", "graph relation in Neo4j")
	}
	if os.Getenv("MAIF_MONGO_URI") != "" {
		check(rep.DocumentBackend == "mongodb", "document in MongoDB")
	}
}
