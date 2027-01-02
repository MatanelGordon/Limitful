package examples

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MatanelGordon/Limitful/go"
)

type closeRecorder struct {
	io.Reader
	closed int
}

func (c *closeRecorder) Close() error { c.closed++; return nil }

func TestCatalog(t *testing.T) {
	c, err := limitful.NewRateController(1)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		size := 3
		if r.URL.Path == "/large" {
			size = 2 << 20
		}
		_, _ = io.WriteString(w, strings.Repeat("x", size))
	}))
	defer server.Close()
	client := catalog(c)

	resp, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	if err := errors.Join(err, resp.Body.Close()); err != nil || string(body) != "xxx" {
		t.Errorf("got %q, %v", body, err)
	}
	if n := c.Snapshot().InFlight; n != 0 {
		t.Errorf("%d slots still held", n)
	}
	if _, err := client.Get(server.URL + "/large"); err == nil || !strings.Contains(err.Error(), "exceeds 1 MiB") {
		t.Errorf("large response: %v", err)
	}

	c.Close(limitful.Drain)
	sent := &closeRecorder{Reader: strings.NewReader("{}")}
	if _, err := client.Post(server.URL, "application/json", sent); !errors.Is(err, limitful.ErrClosed) {
		t.Errorf("closed gate: %v", err)
	}
	if sent.closed == 0 {
		t.Error("the request body of a refused call was not closed")
	}
}
