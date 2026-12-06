// Package flink — клиент Apache Flink для МАИФ: REST JobManager (обзор
// кластера, задания, отмена) и SQL Gateway REST v1 (сессия → SQL-оператор →
// результат) для отправки оконных заданий над Kafka (коннектор Flink Kafka).
//
// В стенде МАИФ v3 кластер Flink не поднимался: клиент проверен на мок-
// сервере REST (flink_test.go); вычисление окон в тестах и e2e — исполнитель
// streaming/engine с тем же интерфейсом streaming.Stream.
package flink

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Client — REST-клиент Flink.
type Client struct {
	JobManager string // http://host:8081
	SQLGateway string // http://host:8083
	HTTP       *http.Client
}

// Overview — GET /overview.
type Overview struct {
	TaskManagers   int    `json:"taskmanagers"`
	SlotsTotal     int    `json:"slots-total"`
	SlotsAvailable int    `json:"slots-available"`
	JobsRunning    int    `json:"jobs-running"`
	JobsFinished   int    `json:"jobs-finished"`
	FlinkVersion   string `json:"flink-version"`
}

// Job — элемент /jobs/overview.
type Job struct {
	ID    string `json:"jid"`
	Name  string `json:"name"`
	State string `json:"state"`
}

func (c *Client) hc() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return &http.Client{Timeout: 30 * time.Second}
}

func (c *Client) do(ctx context.Context, method, url string, in, out any) error {
	var rd io.Reader
	if in != nil {
		b, _ := json.Marshal(in)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rd)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.hc().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("flink: %s %s: HTTP %d: %s", method, url, resp.StatusCode, strings.TrimSpace(string(data)))
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

// Overview — состояние кластера.
func (c *Client) Overview(ctx context.Context) (*Overview, error) {
	var o Overview
	return &o, c.do(ctx, http.MethodGet, c.JobManager+"/overview", nil, &o)
}

// Jobs — список заданий.
func (c *Client) Jobs(ctx context.Context) ([]Job, error) {
	var r struct {
		Jobs []Job `json:"jobs"`
	}
	return r.Jobs, c.do(ctx, http.MethodGet, c.JobManager+"/jobs/overview", nil, &r)
}

// CancelJob — PATCH /jobs/{id}?mode=cancel.
func (c *Client) CancelJob(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodPatch, c.JobManager+"/jobs/"+id+"?mode=cancel", nil, nil)
}

// SQLResult — результат оператора SQL Gateway.
type SQLResult struct {
	Columns []string
	Rows    [][]any
	JobID   string
}

// ExecuteSQL — сессия SQL Gateway, последовательное выполнение операторов
// (DDL источника/приёмника Kafka, INSERT INTO … оконный запрос); результат
// последнего оператора (для INSERT — ID задания).
func (c *Client) ExecuteSQL(ctx context.Context, statements ...string) (*SQLResult, error) {
	var sess struct {
		Handle string `json:"sessionHandle"`
	}
	if err := c.do(ctx, http.MethodPost, c.SQLGateway+"/v1/sessions", map[string]any{"sessionName": "maif"}, &sess); err != nil {
		return nil, err
	}
	defer func() { _ = c.do(context.WithoutCancel(ctx), http.MethodDelete, c.SQLGateway+"/v1/sessions/"+sess.Handle, nil, nil) }()
	var res *SQLResult
	for _, st := range statements {
		var op struct {
			Handle string `json:"operationHandle"`
		}
		if err := c.do(ctx, http.MethodPost, c.SQLGateway+"/v1/sessions/"+sess.Handle+"/statements", map[string]any{"statement": st}, &op); err != nil {
			return nil, err
		}
		r, err := c.fetch(ctx, sess.Handle, op.Handle)
		if err != nil {
			return nil, fmt.Errorf("flink: statement %q: %w", firstLine(st), err)
		}
		res = r
	}
	return res, nil
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i > 0 {
		return s[:i]
	}
	return s
}

func (c *Client) fetch(ctx context.Context, sess, op string) (*SQLResult, error) {
	out := &SQLResult{}
	url := fmt.Sprintf("%s/v1/sessions/%s/operations/%s/result/0", c.SQLGateway, sess, op)
	for i := 0; i < 600; i++ {
		var r struct {
			ResultType string `json:"resultType"`
			JobID      string `json:"jobID"`
			Results    struct {
				Columns []struct {
					Name string `json:"name"`
				} `json:"columns"`
				Data []struct {
					Fields []any `json:"fields"`
				} `json:"data"`
			} `json:"results"`
			NextResultURI string `json:"nextResultUri"`
		}
		if err := c.do(ctx, http.MethodGet, url, nil, &r); err != nil {
			return nil, err
		}
		if r.JobID != "" {
			out.JobID = r.JobID
		}
		if len(out.Columns) == 0 {
			for _, col := range r.Results.Columns {
				out.Columns = append(out.Columns, col.Name)
			}
		}
		for _, d := range r.Results.Data {
			out.Rows = append(out.Rows, d.Fields)
		}
		switch r.ResultType {
		case "EOS":
			return out, nil
		case "NOT_READY":
			select {
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if r.NextResultURI == "" {
			return out, nil
		}
		url = c.SQLGateway + r.NextResultURI
	}
	return out, fmt.Errorf("flink: result polling limit")
}

// TumblingWindowJob — SQL оконного агрегата над Kafka (коннектор
// flink-sql-connector-kafka): source/sink-топики, окно в секундах.
func TumblingWindowJob(brokers, inTopic, outTopic string, windowSec int) []string {
	return []string{
		fmt.Sprintf(`CREATE TABLE maif_in (agent STRING, v DOUBLE, ts TIMESTAMP(3), WATERMARK FOR ts AS ts - INTERVAL '1' SECOND)
WITH ('connector'='kafka','topic'='%s','properties.bootstrap.servers'='%s','scan.startup.mode'='earliest-offset','format'='json')`, inTopic, brokers),
		fmt.Sprintf(`CREATE TABLE maif_out (agent STRING, window_start TIMESTAMP(3), window_end TIMESTAMP(3), cnt BIGINT, total DOUBLE)
WITH ('connector'='kafka','topic'='%s','properties.bootstrap.servers'='%s','format'='json')`, outTopic, brokers),
		fmt.Sprintf(`INSERT INTO maif_out SELECT agent, window_start, window_end, COUNT(*), SUM(v)
FROM TABLE(TUMBLE(TABLE maif_in, DESCRIPTOR(ts), INTERVAL '%d' SECOND)) GROUP BY agent, window_start, window_end`, windowSec),
	}
}
