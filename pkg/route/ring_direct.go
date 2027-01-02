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
	"errors"
	"time"

	"github.com/cloudwego/hertz/internal/bytestr"
	internalStats "github.com/cloudwego/hertz/internal/stats"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/tracer/stats"
	"github.com/cloudwego/hertz/pkg/network"
	"github.com/cloudwego/hertz/pkg/protocol/http1/resp"
)

// RingEngineBinder is optionally implemented by custom network.Transporter
// implementations (such as the MeshLib HTTP ingress ring) that bypass the
// standard HTTP/1.1 reader/writer loop and dispatch parsed requests directly
// to Engine.ServeRingRequest.
type RingEngineBinder interface {
	BindEngine(engine *Engine)
}

// RingRequestHooks connects one pre-parsed ring request to Hertz routing and
// response completion.
type RingRequestHooks struct {
	Populate         func(rc *app.RequestContext)
	RecvHeaderBytes  func() int
	BeforeWrite      func(ctx context.Context, rc *app.RequestContext) error
	WriteAndComplete func(rc *app.RequestContext, hdrBuf, body []byte, connClose bool, handlerEndNS int64) error
	// WriteStream optionally streams rc.Response's body stream incrementally.
	WriteStream func(rc *app.RequestContext, connClose bool, handlerEndNS int64) error
	// AfterFinish runs after tracer DoFinish (if enabled) and before rc is reset
	// or returned to ctxPool.
	AfterFinish func(rc *app.RequestContext)
}

var errRingHijackUnsupported = errors.New("hertz: connection hijack is not supported on meshlib ring")

// ServeRingRequest executes the Hertz middleware/handler chain on an
// already-parsed HTTP/1.1 request without allocating a net.Conn reader/writer,
// formats the wire response into hdrBuf, and hands [hdrBuf, body] to hooks.
func (engine *Engine) ServeRingRequest(c context.Context, hdrBuf []byte, isHTTP11, reqConnClose bool, hooks RingRequestHooks) ([]byte, error) {
	rc := engine.ctxPool.Get().(*app.RequestContext)
	cc := c
	var err error
	defer func() {
		release := func() {
			if hooks.AfterFinish != nil {
				hooks.AfterFinish(rc)
			}
			if rc.IsExiled() {
				return
			}
			rc.SetHijackHandler(nil)
			rc.Reset()
			engine.ctxPool.Put(rc)
		}
		if engine.enableTrace {
			defer release()
			engine.tracerCtl.DoFinish(cc, rc, err)
			return
		}
		release()
	}()

	rc.HTMLRender = engine.htmlRender
	rc.Request.SetIsTLS(false)
	rc.SetEnableTrace(engine.enableTrace)
	rc.Response.Header.SetNoDefaultDate(engine.options.NoDefaultDate)
	rc.Response.Header.SetNoDefaultContentType(engine.options.NoDefaultContentType)
	if engine.options.DisableHeaderNamesNormalizing {
		rc.Request.Header.DisableNormalizing()
		rc.Response.Header.DisableNormalizing()
	}
	if !engine.options.NoDefaultServerHeader {
		rc.Response.Header.SetServerBytes(engine.GetServerName())
	}

	if hooks.Populate != nil {
		hooks.Populate(rc)
	}
	if engine.enableTrace {
		cc = engine.tracerCtl.DoStart(c, rc)
		ti := rc.GetTraceInfo()
		if ti != nil && ti.Stats() != nil {
			cl := rc.Request.Header.ContentLength()
			if cl < 0 {
				cl = 0
			}
			hdrBytes := 0
			if hooks.RecvHeaderBytes != nil {
				hdrBytes = hooks.RecvHeaderBytes()
			} else {
				hdrBytes = len(rc.Request.Header.RawHeaders())
			}
			ti.Stats().SetRecvSize(hdrBytes + cl)
		}
		internalStats.Record(ti, stats.ServerHandleStart, nil)
	}

	engine.ServeHTTP(cc, rc)
	handlerEndNS := time.Now().UnixNano()
	if engine.enableTrace {
		internalStats.Record(rc.GetTraceInfo(), stats.ServerHandleFinish, err)
	}

	if hooks.BeforeWrite != nil {
		if bwErr := hooks.BeforeWrite(cc, rc); bwErr != nil {
			err = bwErr
		}
	}

	connClose := engine.options.DisableKeepalive || reqConnClose || !engine.IsRunning() || rc.Response.ConnectionClose()
	if !rc.IsGet() && rc.IsHead() {
		rc.Response.SkipBody = true
	}
	if rc.GetHijackHandler() != nil {
		connClose = true
		if err == nil {
			err = errRingHijackUnsupported
		}
		if rc.Response.GetHijackWriter() == nil {
			if hooks.WriteAndComplete != nil {
				if engine.enableTrace {
					internalStats.Record(rc.GetTraceInfo(), stats.WriteStart, nil)
				}
				if werr := hooks.WriteAndComplete(rc, nil, nil, true, handlerEndNS); werr != nil && err == nil {
					err = werr
				}
				if engine.enableTrace {
					internalStats.Record(rc.GetTraceInfo(), stats.WriteFinish, err)
				}
			}
			return hdrBuf, err
		}
	}
	if connClose {
		rc.Response.Header.SetCanonical(bytestr.StrConnection, bytestr.StrClose)
	} else if !isHTTP11 {
		rc.Response.Header.SetCanonical(bytestr.StrConnection, bytestr.StrKeepAlive)
	}

	bwFailed := err != nil && !errors.Is(err, errRingHijackUnsupported)
	if rc.Response.GetHijackWriter() != nil {
		if engine.enableTrace {
			internalStats.Record(rc.GetTraceInfo(), stats.WriteStart, nil)
		}
		if !bwFailed {
			if ferr := rc.Response.GetHijackWriter().Finalize(); ferr != nil {
				connClose = true
				if err == nil {
					err = ferr
				}
			}
		} else {
			connClose = true
		}
		if hooks.WriteAndComplete != nil {
			if werr := hooks.WriteAndComplete(rc, nil, nil, connClose, handlerEndNS); werr != nil && err == nil {
				err = werr
			}
		}
		if engine.enableTrace {
			internalStats.Record(rc.GetTraceInfo(), stats.WriteFinish, err)
		}
		return hdrBuf, err
	}

	if rc.Response.IsBodyStream() && hooks.WriteStream != nil {
		if engine.enableTrace {
			internalStats.Record(rc.GetTraceInfo(), stats.WriteStart, nil)
		}
		if werr := hooks.WriteStream(rc, connClose, handlerEndNS); werr != nil {
			err = werr
		}
		if engine.enableTrace {
			ti := rc.GetTraceInfo()
			if ti != nil && ti.Stats() != nil {
				cl := rc.Response.Header.ContentLength()
				if cl < 0 {
					cl = 0
				}
				ti.Stats().SetSendSize(rc.Response.Header.GetHeaderLength() + cl)
			}
			internalStats.Record(ti, stats.WriteFinish, err)
		}
		return hdrBuf, err
	}

	var body []byte
	if rc.Response.IsBodyStream() {
		var streamBuf bytes.Buffer
		zw := network.NewWriter(&streamBuf)
		if werr := resp.Write(&rc.Response, zw); werr != nil {
			err = werr
			connClose = true
		} else if ferr := zw.Flush(); ferr != nil {
			err = ferr
			connClose = true
		}
		hdrBuf = hdrBuf[:0]
		body = streamBuf.Bytes()
	} else {
		sendBody := !rc.Response.MustSkipBody()
		rawBody := rc.Response.BodyBytes()
		if sendBody || len(rawBody) > 0 {
			rc.Response.Header.SetContentLength(len(rawBody))
		}
		hdrBuf = rc.Response.Header.AppendBytes(hdrBuf[:0])
		rc.Response.Header.SetHeaderLength(len(hdrBuf))
		if sendBody && len(rawBody) > 0 {
			body = rawBody
		}
	}

	if hooks.WriteAndComplete != nil {
		if engine.enableTrace {
			internalStats.Record(rc.GetTraceInfo(), stats.WriteStart, nil)
		}
		if werr := hooks.WriteAndComplete(rc, hdrBuf, body, connClose, handlerEndNS); werr != nil {
			err = werr
		}
		if engine.enableTrace {
			ti := rc.GetTraceInfo()
			if ti != nil && ti.Stats() != nil {
				cl := rc.Response.Header.ContentLength()
				if cl < 0 {
					cl = 0
				}
				ti.Stats().SetSendSize(rc.Response.Header.GetHeaderLength() + cl)
			}
			internalStats.Record(ti, stats.WriteFinish, err)
		}
	}
	return hdrBuf, err
}
