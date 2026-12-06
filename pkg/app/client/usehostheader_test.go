package client

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/cloudwego/hertz/pkg/protocol"
)

func TestUseHostHeaderKeepsAuthority(t *testing.T) {
	var observed string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		observed = r.Host
		_, _ = io.WriteString(w, "ok")
	}))
	defer server.Close()

	c, err := NewClient()
	if err != nil {
		t.Fatal(err)
	}
	req := protocol.AcquireRequest()
	defer protocol.ReleaseRequest(req)
	resp := protocol.AcquireResponse()
	defer protocol.ReleaseResponse(resp)
	req.SetRequestURI(server.URL + "/hello")
	req.Header.SetHost("example.com")
	req.UseHostHeader = true
	if err := c.Do(context.Background(), req, resp); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != 200 || observed != "example.com" {
		t.Fatalf("status=%d host=%q", resp.StatusCode(), observed)
	}
}
