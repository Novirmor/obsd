package e2e

import (
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// A live tail on a query node shows a line that only the ingester holds.
func TestSplitLiveTail(t *testing.T) {
	queryBase := os.Getenv("OBS_E2E_QUERY_ADDR")
	if queryBase == "" {
		t.Skip("OBS_E2E_QUERY_ADDR not set")
	}
	ing := stack(t)
	service := fmt.Sprintf("tail-%d", time.Now().UnixNano())
	q := url.Values{"query": {fmt.Sprintf(`{service_name=%q}`, service)}}
	c, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(queryBase, "http")+"/loki/api/v1/tail?"+q.Encode(), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	_ = resp.Body.Close()
	defer c.Close()
	push := fmt.Sprintf(`{"streams":[{"stream":{"service_name":%q},"values":[["%d","hello live"]]}]}`, service, time.Now().UnixNano())
	if code, b := ing.raw("POST", "/loki/api/v1/push", nil, "application/json", []byte(push), nil); code != 204 {
		t.Fatalf("push: %d %s", code, b)
	}
	_ = c.SetReadDeadline(time.Now().Add(20 * time.Second))
	_, msg, err := c.ReadMessage()
	if err != nil || !strings.Contains(string(msg), "hello live") {
		t.Fatalf("got %s, %v", msg, err)
	}
}
