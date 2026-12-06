package flink

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// Мок REST Flink (JobManager + SQL Gateway v1) по формату API Flink 1.20.
func flinkMock() (*httptest.Server, *[]string) {
	var mu sync.Mutex
	var stmts []string
	mux := http.NewServeMux()
	mux.HandleFunc("/overview", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"taskmanagers": 1, "slots-total": 4, "slots-available": 3, "jobs-running": 1, "flink-version": "1.20.0"})
	})
	mux.HandleFunc("/jobs/overview", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"jobs": []map[string]string{{"jid": "j1", "name": "insert-into_maif_out", "state": "RUNNING"}}})
	})
	mux.HandleFunc("/v1/sessions", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"sessionHandle": "s1"})
	})
	mux.HandleFunc("/v1/sessions/s1", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("/v1/sessions/s1/statements", func(w http.ResponseWriter, r *http.Request) {
		var b struct{ Statement string }
		_ = json.NewDecoder(r.Body).Decode(&b)
		mu.Lock()
		stmts = append(stmts, b.Statement)
		n := len(stmts)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]string{"operationHandle": "op" + string(rune('0'+n))})
	})
	mux.HandleFunc("/v1/sessions/s1/operations/", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		last := stmts[len(stmts)-1]
		mu.Unlock()
		if strings.HasPrefix(last, "INSERT") {
			_ = json.NewEncoder(w).Encode(map[string]any{"resultType": "EOS", "jobID": "j1",
				"results": map[string]any{"columns": []map[string]string{{"name": "job id"}}, "data": []map[string]any{{"fields": []string{"j1"}}}}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"resultType": "EOS", "results": map[string]any{"columns": []map[string]string{{"name": "result"}}, "data": []map[string]any{{"fields": []string{"OK"}}}}})
	})
	return httptest.NewServer(mux), &stmts
}

func TestFlinkClient_Mock(t *testing.T) {
	srv, stmts := flinkMock()
	defer srv.Close()
	c := &Client{JobManager: srv.URL, SQLGateway: srv.URL}
	ctx := context.Background()
	o, err := c.Overview(ctx)
	if err != nil || o.FlinkVersion != "1.20.0" || o.TaskManagers != 1 {
		t.Fatalf("%+v %v", o, err)
	}
	res, err := c.ExecuteSQL(ctx, TumblingWindowJob("127.0.0.1:9092", "maif.events", "maif.windows", 5)...)
	if err != nil || res.JobID != "j1" {
		t.Fatalf("%+v %v", res, err)
	}
	if len(*stmts) != 3 || !strings.Contains((*stmts)[2], "TUMBLE(TABLE maif_in") {
		t.Fatalf("statements %v", *stmts)
	}
	jobs, err := c.Jobs(ctx)
	if err != nil || len(jobs) != 1 || jobs[0].State != "RUNNING" {
		t.Fatalf("%v %v", jobs, err)
	}
	if err := (&Client{JobManager: srv.URL + "/nope"}).CancelJob(ctx, "x"); err == nil {
		t.Fatal("404 not reported")
	}
}
