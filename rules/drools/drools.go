// Package drools — адаптер rules.Engine к Drools через KIE Server REST API
// (POST /services/rest/server/containers/instances/{container},
// batch-execution: insert → fire-all-rules → get-objects).
//
// Факт input вставляется как объект класса FactClass (по умолчанию
// "com.ciriycpro.maif.Fact"); правила контейнера выставляют в нём поля
// allow / reasons. Сервер KIE в стенде не поднимался — адаптер проверен
// тестом на мок-сервере KIE (rules/drools: drools_test.go).
package drools

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/ciriycpro/maif/rules"
)

// Config — KIE Server.
type Config struct {
	BaseURL    string // http://host:8080/kie-server
	User, Pass string
	FactClass  string
	HTTPClient *http.Client
}

// Engine — rules.Engine на Drools/KIE Server.
type Engine struct{ cfg Config }

// New создаёт адаптер.
func New(cfg Config) *Engine {
	if cfg.FactClass == "" {
		cfg.FactClass = "com.ciriycpro.maif.Fact"
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = http.DefaultClient
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	return &Engine{cfg: cfg}
}

// Evaluate — query = ID контейнера KIE.
func (e *Engine) Evaluate(ctx context.Context, container string, input map[string]any) (*rules.Decision, error) {
	body := map[string]any{
		"lookup": nil,
		"commands": []any{
			map[string]any{"insert": map[string]any{"object": map[string]any{e.cfg.FactClass: input}, "out-identifier": "fact", "return-object": true}},
			map[string]any{"fire-all-rules": map[string]any{"out-identifier": "fired"}},
		},
	}
	b, _ := json.Marshal(body)
	url := fmt.Sprintf("%s/services/rest/server/containers/instances/%s", e.cfg.BaseURL, container)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-KIE-ContentType", "JSON")
	if e.cfg.User != "" {
		req.SetBasicAuth(e.cfg.User, e.cfg.Pass)
	}
	resp, err := e.cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("drools: HTTP %d: %s", resp.StatusCode, data)
	}
	var kr struct {
		Type   string `json:"type"`
		Msg    string `json:"msg"`
		Result struct {
			Exec struct {
				Results []struct {
					Key   string          `json:"key"`
					Value json.RawMessage `json:"value"`
				} `json:"results"`
			} `json:"execution-results"`
		} `json:"result"`
	}
	if err := json.Unmarshal(data, &kr); err != nil {
		return nil, fmt.Errorf("drools: decode: %w", err)
	}
	if kr.Type != "SUCCESS" {
		return nil, fmt.Errorf("drools: %s: %s", kr.Type, kr.Msg)
	}
	d := &rules.Decision{Result: map[string]any{}}
	for _, r := range kr.Result.Exec.Results {
		var v any
		_ = json.Unmarshal(r.Value, &v)
		d.Result[r.Key] = v
		if r.Key != "fact" {
			continue
		}
		fact, _ := v.(map[string]any)
		if inner, ok := fact[e.cfg.FactClass].(map[string]any); ok {
			fact = inner
		}
		d.Allow, _ = fact["allow"].(bool)
		if rs, ok := fact["reasons"].([]any); ok {
			for _, x := range rs {
				d.Reasons = append(d.Reasons, fmt.Sprint(x))
			}
		}
	}
	return d, nil
}

var _ rules.Engine = (*Engine)(nil)
