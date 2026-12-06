package example

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"
)

func TestExampleRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	app, err := NewDemoApplication()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	app.out = &buf
	if err := app.Run(ctx, "pump schedule"); err != nil {
		t.Fatal(err)
	}
	if err := app.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "-> analyzer-1 (amount 17)") || !strings.Contains(buf.String(), "empty=[reporter-1]") {
		t.Fatalf("unexpected output: %s", buf.String())
	}
	t.Log(buf.String())
}
