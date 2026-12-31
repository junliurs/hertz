/*
 * Copyright 2026 CloudWeGo Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package route

import (
	"bytes"
	"context"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/config"
	"github.com/cloudwego/hertz/pkg/network"
)

type fakeRingTransporter struct {
	bound *Engine
}

func (f *fakeRingTransporter) BindEngine(engine *Engine) {
	f.bound = engine
}

func (f *fakeRingTransporter) ListenAndServe(onData network.OnData) error {
	return nil
}

func (f *fakeRingTransporter) Close() error {
	return nil
}

func (f *fakeRingTransporter) Shutdown(ctx context.Context) error {
	return nil
}

func TestRingDirectServeAndBinder(t *testing.T) {
	ft := &fakeRingTransporter{}
	opt := config.NewOptions(nil)
	opt.TransporterNewer = func(options *config.Options) network.Transporter { return ft }
	engine := NewEngine(opt)
	if err := engine.Init(); err != nil {
		t.Fatal(err)
	}
	if err := engine.MarkAsRunning(); err != nil {
		t.Fatal(err)
	}
	engine.GET("/ping", func(ctx context.Context, c *app.RequestContext) {
		c.Response.Header.Set("X-Seen-Header", string(c.Request.Header.Peek("X-Custom")))
		c.String(200, "pong")
	})
	engine.POST("/echo", func(ctx context.Context, c *app.RequestContext) {
		c.Data(200, "text/plain", c.Request.Body())
	})
	engine.HEAD("/head", func(ctx context.Context, c *app.RequestContext) {
		c.Response.Header.SetContentLength(12)
		c.SetStatusCode(200)
	})
	engine.GET("/stream", func(ctx context.Context, c *app.RequestContext) {
		c.SetStatusCode(200)
		c.SetBodyStream(bytes.NewBufferString("stream-data"), len("stream-data"))
	})

	if err := engine.listenAndServe(); err != nil {
		t.Fatal(err)
	}
	if ft.bound != engine {
		t.Fatalf("BindEngine did not bind engine")
	}

	var hdrBuf []byte
	var beforeWriteCalls int32
	var gotHdr, gotBody string
	var gotClose bool
	var gotHandlerEnd int64

	// GET with BeforeWrite hook and keep-alive.
	hdrBuf, err := engine.ServeRingRequest(context.Background(), hdrBuf, true, false, RingRequestHooks{
		Populate: func(rc *app.RequestContext) {
			rc.Request.Header.SetMethodBytes([]byte("GET"))
			rc.Request.Header.SetRequestURIBytes([]byte("/ping"))
			rc.Request.Header.SetHostBytes([]byte("example.local"))
			rc.Request.Header.SetHTTPVersion(1, 1)
			rc.Request.Header.AddParsedHeaderBytes([]byte("X-Custom"), []byte("hello"))
		},
		BeforeWrite: func(ctx context.Context, rc *app.RequestContext) error {
			atomic.AddInt32(&beforeWriteCalls, 1)
			rc.Response.Header.AddParsedHeaderBytes([]byte("x-hook"), []byte("ran"))
			return nil
		},
		WriteAndComplete: func(rc *app.RequestContext, h, b []byte, connClose bool, handlerEndNS int64) error {
			gotHdr = string(h)
			gotBody = string(b)
			gotClose = connClose
			gotHandlerEnd = handlerEndNS
			return nil
		},
	})
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	if beforeWriteCalls != 1 || gotClose || gotHandlerEnd == 0 || gotBody != "pong" {
		t.Fatalf("GET unexpected: bw=%d close=%v end=%d body=%q", beforeWriteCalls, gotClose, gotHandlerEnd, gotBody)
	}
	if !strings.Contains(gotHdr, "X-Seen-Header: hello") || !strings.Contains(gotHdr, "X-Hook: ran") || !strings.Contains(gotHdr, "Content-Length: 4") {
		t.Fatalf("GET hdr=%q", gotHdr)
	}

	// POST with request close.
	hdrBuf, err = engine.ServeRingRequest(context.Background(), hdrBuf, true, true, RingRequestHooks{
		Populate: func(rc *app.RequestContext) {
			rc.Request.Header.SetMethodBytes([]byte("POST"))
			rc.Request.Header.SetRequestURIBytes([]byte("/echo"))
			rc.Request.Header.SetHostBytes([]byte("example.local"))
			rc.Request.Header.SetHTTPVersion(1, 1)
			rc.Request.Header.InitContentLengthWithValue(5)
			rc.Request.Header.SetConnectionClose(true)
			rc.Request.SetBodyRaw([]byte("12345"))
		},
		WriteAndComplete: func(rc *app.RequestContext, h, b []byte, connClose bool, _ int64) error {
			gotHdr = string(h)
			gotBody = string(b)
			gotClose = connClose
			return nil
		},
	})
	if err != nil {
		t.Fatalf("POST failed: %v", err)
	}
	if !gotClose || gotBody != "12345" || !strings.Contains(gotHdr, "Connection: close") {
		t.Fatalf("POST unexpected: close=%v body=%q hdr=%q", gotClose, gotBody, gotHdr)
	}

	// HEAD skips body.
	hdrBuf, err = engine.ServeRingRequest(context.Background(), hdrBuf, false, false, RingRequestHooks{
		Populate: func(rc *app.RequestContext) {
			rc.Request.Header.SetMethodBytes([]byte("HEAD"))
			rc.Request.Header.SetRequestURIBytes([]byte("/head"))
			rc.Request.Header.SetHostBytes([]byte("example.local"))
			rc.Request.Header.SetHTTPVersion(1, 0)
		},
		WriteAndComplete: func(rc *app.RequestContext, h, b []byte, connClose bool, _ int64) error {
			gotHdr = string(h)
			gotBody = string(b)
			gotClose = connClose
			return nil
		},
	})
	if err != nil {
		t.Fatalf("HEAD failed: %v", err)
	}
	if gotClose || gotBody != "" || !strings.Contains(gotHdr, "Connection: keep-alive") {
		t.Fatalf("HEAD unexpected: close=%v body=%q hdr=%q", gotClose, gotBody, gotHdr)
	}

	// Stream response formats full HTTP response into body with empty hdrBuf.
	hdrBuf, err = engine.ServeRingRequest(context.Background(), hdrBuf, true, false, RingRequestHooks{
		Populate: func(rc *app.RequestContext) {
			rc.Request.Header.SetMethodBytes([]byte("GET"))
			rc.Request.Header.SetRequestURIBytes([]byte("/stream"))
			rc.Request.Header.SetHostBytes([]byte("example.local"))
			rc.Request.Header.SetHTTPVersion(1, 1)
		},
		WriteAndComplete: func(rc *app.RequestContext, h, b []byte, _ bool, _ int64) error {
			gotHdr = string(h)
			gotBody = string(b)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("stream failed: %v", err)
	}
	if gotHdr != "" || !strings.Contains(gotBody, "stream-data") {
		t.Fatalf("stream unexpected: hdr=%q body=%q", gotHdr, gotBody)
	}
	// Ensure io import is used only if needed.
	_ = io.Discard
}
