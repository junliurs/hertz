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

package app

import "context"

// ServerLifecycle is an optional protocol-level hook around the HTTP server
// request lifecycle. Unlike a normal middleware it runs outside the handler
// chain, so it can see the parsed request before any middleware, rewrite the
// response right before it is written, and observe the final flush result.
type ServerLifecycle interface {
	// ServerBegin runs after the request is fully read and before the handler
	// chain. A non-nil replacement context is used for the remaining phases.
	// When shortCircuit is true the handler chain is skipped and the response
	// is written as-is.
	ServerBegin(ctx context.Context, c *RequestContext) (ctxOut context.Context, shortCircuit bool, err error)
	// ServerResponse runs after the handler chain and before the response is
	// written to the connection.
	ServerResponse(ctx context.Context, c *RequestContext) error
	// ServerComplete runs after the response has been flushed. ioErr is the
	// write/flush error, if any.
	ServerComplete(ctx context.Context, c *RequestContext, ioErr error)
}
