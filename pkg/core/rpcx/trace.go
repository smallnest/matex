// Cross-process trace propagation for rpcx: the W3C trace context rides in
// the request metadata (traceparent key), which rpcx copies from
// ctx.Value(share.ReqMetaDataKey) onto the wire and back into the request
// message on the server. The server plugin opens a span parented to the
// caller's trace; the client wrapper opens one and stamps the metadata. Both
// are no-ops when tracing is off, so they are wired unconditionally.
package rpcx

import (
	"context"
	"maps"

	rpcxclient "github.com/smallnest/rpcx/client"
	"github.com/smallnest/rpcx/protocol"
	rpcxserver "github.com/smallnest/rpcx/server"
	"github.com/smallnest/rpcx/share"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/smallnest/matex/pkg/core/obs"
)

type (
	spanKey    struct{}
	spanCtxKey struct{}
)

// tracePlugin opens a server span per request and closes it after the handler
// returns.
type tracePlugin struct{}

var (
	_ rpcxserver.PreHandleRequestPlugin = tracePlugin{}
	_ rpcxserver.PostCallPlugin         = tracePlugin{}
)

func (tracePlugin) PreHandleRequest(ctx context.Context, r *protocol.Message) error {
	sc, ok := ctx.(*share.Context)
	if !ok {
		return nil
	}
	parentCtx := ctx
	if len(r.Metadata) > 0 {
		parentCtx = obs.Extract(ctx, propagation.MapCarrier(r.Metadata))
	}
	serviceMethod := r.ServicePath + "." + r.ServiceMethod
	spanCtx, span := obs.StartRPCSpan(parentCtx, serviceMethod, trace.SpanKindServer,
		attribute.String("rpc.system", "rpcx"),
		attribute.String("rpc.service", r.ServicePath),
		attribute.String("rpc.method", r.ServiceMethod),
	)
	if !span.IsRecording() {
		return nil
	}
	sc.SetValue(spanKey{}, span)
	sc.SetValue(spanCtxKey{}, spanCtx)
	if traceID := obs.SpanTraceID(spanCtx); traceID != "" {
		sc.SetValue(obs.TraceIDContextKey(), traceID)
	}
	return nil
}

func (tracePlugin) PostCall(ctx context.Context, _, _ string, _, reply any, err error) (any, error) {
	if span, ok := ctx.Value(spanKey{}).(trace.Span); ok && span.IsRecording() {
		obs.EndRPCSpan(span, err)
	}
	return reply, err
}

// traceXClient wraps an XClient to open a client span and stamp W3C trace
// headers into rpcx request metadata on every Call and Go.
type traceXClient struct {
	rpcxclient.XClient
}

func (c *traceXClient) startClientSpan(ctx context.Context, serviceMethod string) (context.Context, trace.Span) {
	if inner, ok := ctx.Value(spanCtxKey{}).(context.Context); ok {
		ctx = inner
	}
	ctx, span := obs.StartRPCSpan(ctx, serviceMethod, trace.SpanKindClient,
		attribute.String("rpc.system", "rpcx"),
		attribute.String("rpc.method", serviceMethod),
	)
	if !span.IsRecording() {
		return ctx, span
	}
	return withTrace(ctx), span
}

func (c *traceXClient) Call(ctx context.Context, serviceMethod string, args, reply any) (err error) {
	callCtx, span := c.startClientSpan(ctx, serviceMethod)
	if !span.IsRecording() {
		return c.XClient.Call(callCtx, serviceMethod, args, reply)
	}
	defer func() {
		obs.EndRPCSpan(span, err)
	}()
	return c.XClient.Call(callCtx, serviceMethod, args, reply)
}

func (c *traceXClient) Go(ctx context.Context, serviceMethod string, args, reply any, done chan *rpcxclient.Call) (*rpcxclient.Call, error) {
	callCtx, span := c.startClientSpan(ctx, serviceMethod)
	if !span.IsRecording() {
		return c.XClient.Go(callCtx, serviceMethod, args, reply, done)
	}

	userDone := done
	if userDone == nil {
		userDone = make(chan *rpcxclient.Call, 1)
	}
	proxy := make(chan *rpcxclient.Call, 1)
	call, err := c.XClient.Go(callCtx, serviceMethod, args, reply, proxy)
	if err != nil {
		obs.EndRPCSpan(span, err)
		return call, err
	}

	go func() {
		res := <-proxy
		obs.EndRPCSpan(span, res.Error)
		res.Done = userDone
		userDone <- res
	}()

	return &rpcxclient.Call{
		ServiceMethod: serviceMethod,
		Args:          args,
		Reply:         reply,
		Done:          userDone,
	}, nil
}

func withTrace(ctx context.Context) context.Context {
	var meta map[string]string
	if existing, ok := ctx.Value(share.ReqMetaDataKey).(map[string]string); ok {
		meta = maps.Clone(existing)
	} else {
		meta = make(map[string]string, 2)
	}
	obs.Inject(ctx, propagation.MapCarrier(meta))
	return context.WithValue(ctx, share.ReqMetaDataKey, meta)
}
