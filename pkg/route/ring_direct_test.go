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
	"github.com/cloudwego/hertz/pkg/common/tracer/stats"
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

type fakeRingExtWriter struct {
	buf       bytes.Buffer
	finalized int
}

func (w *fakeRingExtWriter) Write(p []byte) (int, error) { return w.buf.Write(p) }
func (w *fakeRingExtWriter) Flush() error                { return nil }
func (w *fakeRingExtWriter) Finalize() error             { w.finalized++; return nil }

type fakeRingTracer struct {
	recvSize int
	sendSize int
	events   []stats.Event
}

func (ft *fakeRingTracer) Start(ctx context.Context, c *app.RequestContext) context.Context {
	return ctx
}

func (ft *fakeRingTracer) Finish(ctx context.Context, c *app.RequestContext) {
	ti := c.GetTraceInfo()
	if ti == nil || ti.Stats() == nil {
		return
	}
	ft.recvSize = ti.Stats().RecvSize()
	ft.sendSize = ti.Stats().SendSize()
	for _, ev := range []stats.Event{stats.ServerHandleStart, stats.ServerHandleFinish, stats.WriteStart, stats.WriteFinish} {
		if ti.Stats().GetEvent(ev) != nil {
			ft.events = append(ft.events, ev)
		}
	}
}

func TestRingDirectHijackAndTrace(t *testing.T) {
	tr := &fakeRingTracer{}
	opt := config.NewOptions(nil)
	opt.Tracers = append(opt.Tracers, tr)
	opt.TransporterNewer = func(options *config.Options) network.Transporter { return &fakeRingTransporter{} }
	engine := NewEngine(opt)
	if err := engine.Init(); err != nil {
		t.Fatal(err)
	}
	if err := engine.MarkAsRunning(); err != nil {
		t.Fatal(err)
	}
	if err := engine.listenAndServe(); err != nil {
		t.Fatal(err)
	}
	engine.GET("/hijack", func(ctx context.Context, c *app.RequestContext) {
		hw := &fakeRingExtWriter{}
		_, _ = hw.Write([]byte("raw"))
		c.Response.HijackWriter(hw)
	})
	engine.POST("/trace", func(ctx context.Context, c *app.RequestContext) {
		c.String(200, "hello")
	})

	var completeCalls int32
	var gotHdrLen, gotBodyLen int
	_, err := engine.ServeRingRequest(context.Background(), nil, true, false, RingRequestHooks{
		Populate: func(rc *app.RequestContext) {
			if rc.GetHijackHandler() != nil {
				t.Errorf("stale HijackHandler survived pool recycle")
			}
			rc.Request.Header.SetMethodBytes([]byte("GET"))
			rc.Request.Header.SetRequestURIBytes([]byte("/hijack"))
			rc.Request.Header.SetHostBytes([]byte("example.local"))
			rc.Request.Header.SetHTTPVersion(1, 1)
		},
		WriteAndComplete: func(rc *app.RequestContext, h, b []byte, _ bool, _ int64) error {
			atomic.AddInt32(&completeCalls, 1)
			gotHdrLen = len(h)
			gotBodyLen = len(b)
			if hw, ok := rc.Response.GetHijackWriter().(*fakeRingExtWriter); !ok || hw.finalized != 1 {
				t.Errorf("expected Finalize called once before WriteAndComplete")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("hijack failed: %v", err)
	}
	if completeCalls != 1 || gotHdrLen != 0 || gotBodyLen != 0 {
		t.Fatalf("hijack complete=%d hdr=%d body=%d", completeCalls, gotHdrLen, gotBodyLen)
	}
	sawWriteStart := false
	sawWriteFinish := false
	for _, ev := range tr.events {
		if ev == stats.WriteStart {
			sawWriteStart = true
		}
		if ev == stats.WriteFinish {
			sawWriteFinish = true
		}
	}
	if !sawWriteStart || !sawWriteFinish {
		t.Fatalf("hijack missing write trace events: %v", tr.events)
	}

	// Next pooled RequestContext must not inherit HijackHandler; also verify trace stats.
	tr.events = nil
	tr.recvSize = 0
	tr.sendSize = 0
	const wantHdrBytes = 123
	_, err = engine.ServeRingRequest(context.Background(), nil, true, false, RingRequestHooks{
		Populate: func(rc *app.RequestContext) {
			if rc.GetHijackHandler() != nil {
				t.Errorf("stale HijackHandler leaked across requests")
			}
			rc.Request.Header.SetMethodBytes([]byte("POST"))
			rc.Request.Header.SetRequestURIBytes([]byte("/trace"))
			rc.Request.Header.SetHostBytes([]byte("example.local"))
			rc.Request.Header.SetHTTPVersion(1, 1)
			rc.Request.Header.AddParsedHeaderBytes([]byte("Cookie"), []byte("a=1; b=2"))
			rc.Request.Header.SetContentLength(4)
			rc.Request.SetBodyRaw([]byte("ping"))
		},
		RecvHeaderBytes: func() int { return wantHdrBytes },
		WriteAndComplete: func(rc *app.RequestContext, h, b []byte, _ bool, _ int64) error {
			return nil
		},
	})
	if err != nil {
		t.Fatalf("trace failed: %v", err)
	}
	if tr.recvSize != wantHdrBytes+4 || tr.sendSize <= 0 || len(tr.events) != 4 {
		t.Fatalf("trace stats incomplete: recv=%d (want %d) send=%d events=%d", tr.recvSize, wantHdrBytes+4, tr.sendSize, len(tr.events))
	}

	// Empty comma-separated Trailer tokens and duplicate Host / TE: chunked in AddParsedHeaderBytes.
	var hdrClose bool
	_, err = engine.ServeRingRequest(context.Background(), nil, true, false, RingRequestHooks{
		Populate: func(rc *app.RequestContext) {
			rc.Request.Header.SetMethodBytes([]byte("POST"))
			rc.Request.Header.SetRequestURIBytes([]byte("/trace"))
			rc.Request.Header.SetHostBytes([]byte("a.local"))
			rc.Request.Header.SetHTTPVersion(1, 1)
			rc.Request.Header.AddParsedHeaderBytes([]byte("Host"), []byte("b.local"))
			rc.Request.Header.AddParsedHeaderBytes([]byte("Transfer-Encoding"), []byte("chunked"))
			rc.Request.Header.AddParsedHeaderBytes([]byte("Trailer"), []byte(",x-foo, ,x-bar"))
			if string(rc.Request.Header.Host()) != "b.local" {
				t.Errorf("Host override failed: %q", rc.Request.Header.Host())
			}
			hostCount := 0
			rc.Request.Header.VisitAll(func(k, _ []byte) {
				if strings.EqualFold(string(k), "host") {
					hostCount++
				}
				if strings.EqualFold(string(k), "transfer-encoding") {
					t.Errorf("unexpected Transfer-Encoding retained: %q", k)
				}
			})
			if hostCount != 1 {
				t.Errorf("expected 1 Host header, got %d", hostCount)
			}
		},
		WriteAndComplete: func(rc *app.RequestContext, h, b []byte, cc bool, _ int64) error {
			hdrClose = cc
			return nil
		},
	})
	if err != nil || hdrClose {
		t.Fatalf("header parity failed: err=%v close=%v", err, hdrClose)
	}

	// rc.Hijack(fn) without HijackWriter returns unsupported error and forces Connection: close.
	engine.GET("/hijackonly", func(ctx context.Context, c *app.RequestContext) {
		c.Hijack(func(network.Conn) {})
	})
	var hijackClose bool
	_, err = engine.ServeRingRequest(context.Background(), nil, true, false, RingRequestHooks{
		Populate: func(rc *app.RequestContext) {
			rc.Request.Header.SetMethodBytes([]byte("GET"))
			rc.Request.Header.SetRequestURIBytes([]byte("/hijackonly"))
			rc.Request.Header.SetHostBytes([]byte("example.local"))
			rc.Request.Header.SetHTTPVersion(1, 1)
		},
		WriteAndComplete: func(rc *app.RequestContext, h, b []byte, cc bool, _ int64) error {
			hijackClose = cc
			return nil
		},
	})
	if err == nil || !hijackClose {
		t.Fatalf("hijack-only expected error + connClose, got err=%v close=%v", err, hijackClose)
	}

	// HijackWriter + rc.Hijack preserves errRingHijackUnsupported; BeforeWrite error skips Finalize().
	engine.GET("/hijackboth", func(ctx context.Context, c *app.RequestContext) {
		hw := &fakeRingExtWriter{}
		c.Response.HijackWriter(hw)
		c.Hijack(func(network.Conn) {})
	})
	var bothClose bool
	_, err = engine.ServeRingRequest(context.Background(), nil, true, false, RingRequestHooks{
		Populate: func(rc *app.RequestContext) {
			rc.Request.Header.SetMethodBytes([]byte("GET"))
			rc.Request.Header.SetRequestURIBytes([]byte("/hijackboth"))
			rc.Request.Header.SetHostBytes([]byte("example.local"))
			rc.Request.Header.SetHTTPVersion(1, 1)
		},
		WriteAndComplete: func(rc *app.RequestContext, h, b []byte, cc bool, _ int64) error {
			bothClose = cc
			return nil
		},
	})
	if err != errRingHijackUnsupported || !bothClose {
		t.Fatalf("hijackboth expected errRingHijackUnsupported + connClose, got err=%v close=%v", err, bothClose)
	}

	var bwHW *fakeRingExtWriter
	var bwClose bool
	engine.GET("/hijackbw", func(ctx context.Context, c *app.RequestContext) {
		bwHW = &fakeRingExtWriter{}
		c.Response.HijackWriter(bwHW)
	})
	bwErr := io.ErrUnexpectedEOF
	_, err = engine.ServeRingRequest(context.Background(), nil, true, false, RingRequestHooks{
		Populate: func(rc *app.RequestContext) {
			rc.Request.Header.SetMethodBytes([]byte("GET"))
			rc.Request.Header.SetRequestURIBytes([]byte("/hijackbw"))
			rc.Request.Header.SetHostBytes([]byte("example.local"))
			rc.Request.Header.SetHTTPVersion(1, 1)
		},
		BeforeWrite: func(ctx context.Context, rc *app.RequestContext) error {
			return bwErr
		},
		WriteAndComplete: func(rc *app.RequestContext, h, b []byte, cc bool, _ int64) error {
			bwClose = cc
			return nil
		},
	})
	if err != bwErr || !bwClose || bwHW == nil || bwHW.finalized != 0 {
		t.Fatalf("hijackbw expected bwErr + close + finalized=0, got err=%v close=%v hw=%+v", err, bwClose, bwHW)
	}
}

type orderTracer struct {
	events []string
	body   string
}

func (ot *orderTracer) Start(ctx context.Context, c *app.RequestContext) context.Context {
	return ctx
}

func (ot *orderTracer) Finish(ctx context.Context, c *app.RequestContext) {
	ot.events = append(ot.events, "finish")
	ot.body = string(c.Request.Body())
}

func TestRingDirectAfterFinishOrdering(t *testing.T) {
	tr := &orderTracer{}
	opt := config.NewOptions(nil)
	opt.Tracers = append(opt.Tracers, tr)
	opt.TransporterNewer = func(options *config.Options) network.Transporter { return &fakeRingTransporter{} }
	engine := NewEngine(opt)
	if err := engine.Init(); err != nil {
		t.Fatal(err)
	}
	if err := engine.MarkAsRunning(); err != nil {
		t.Fatal(err)
	}
	if err := engine.listenAndServe(); err != nil {
		t.Fatal(err)
	}
	engine.POST("/normal", func(ctx context.Context, c *app.RequestContext) {
		c.String(200, "ok")
	})
	engine.POST("/stream", func(ctx context.Context, c *app.RequestContext) {
		c.SetStatusCode(200)
		c.SetBodyStream(bytes.NewBufferString("stream-ok"), len("stream-ok"))
	})

	// Normal response: AfterFinish must run after Tracer.Finish and before Reset.
	raw1 := []byte("first-body")
	tr.events = nil
	tr.body = ""
	var afterBody string
	_, err := engine.ServeRingRequest(context.Background(), nil, true, false, RingRequestHooks{
		Populate: func(rc *app.RequestContext) {
			rc.Request.Header.SetMethodBytes([]byte("POST"))
			rc.Request.Header.SetRequestURIBytes([]byte("/normal"))
			rc.Request.Header.SetHostBytes([]byte("example.local"))
			rc.Request.Header.SetHTTPVersion(1, 1)
			rc.Request.Header.SetContentLength(len(raw1))
			rc.Request.SetBodyRaw(raw1)
		},
		WriteAndComplete: func(rc *app.RequestContext, h, b []byte, _ bool, _ int64) error {
			tr.events = append(tr.events, "write")
			return nil
		},
		AfterFinish: func(rc *app.RequestContext) {
			tr.events = append(tr.events, "after")
			afterBody = string(rc.Request.Body())
			copy(raw1, "OVERWRITTE")
		},
	})
	if err != nil {
		t.Fatalf("normal failed: %v", err)
	}
	if strings.Join(tr.events, ",") != "write,finish,after" {
		t.Fatalf("normal order=%v want [write finish after]", tr.events)
	}
	if tr.body != "first-body" || afterBody != "first-body" {
		t.Fatalf("normal body finish=%q after=%q want first-body", tr.body, afterBody)
	}

	// Stream response: same ordering guarantee.
	raw2 := []byte("second-body")
	tr.events = nil
	tr.body = ""
	afterBody = ""
	_, err = engine.ServeRingRequest(context.Background(), nil, true, false, RingRequestHooks{
		Populate: func(rc *app.RequestContext) {
			rc.Request.Header.SetMethodBytes([]byte("POST"))
			rc.Request.Header.SetRequestURIBytes([]byte("/stream"))
			rc.Request.Header.SetHostBytes([]byte("example.local"))
			rc.Request.Header.SetHTTPVersion(1, 1)
			rc.Request.Header.SetContentLength(len(raw2))
			rc.Request.SetBodyRaw(raw2)
		},
		WriteStream: func(rc *app.RequestContext, _ bool, _ int64) error {
			tr.events = append(tr.events, "writeStream")
			return nil
		},
		AfterFinish: func(rc *app.RequestContext) {
			tr.events = append(tr.events, "after")
			afterBody = string(rc.Request.Body())
			copy(raw2, "OVERWRITTEN")
		},
	})
	if err != nil {
		t.Fatalf("stream failed: %v", err)
	}
	if strings.Join(tr.events, ",") != "writeStream,finish,after" {
		t.Fatalf("stream order=%v want [writeStream finish after]", tr.events)
	}
	if tr.body != "second-body" || afterBody != "second-body" {
		t.Fatalf("stream body finish=%q after=%q want second-body", tr.body, afterBody)
	}
}
