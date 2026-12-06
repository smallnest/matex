package grpcx

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/smallnest/matex/pkg/core/obs"
)

// mdCarrier adapts grpc metadata.MD to OpenTelemetry's TextMapCarrier.
// gRPC downcases metadata keys automatically on the wire, and Set overwrites
// rather than appends so forwarded traceparent headers never duplicate.
type mdCarrier metadata.MD

func (c mdCarrier) Get(k string) string {
	vals := metadata.MD(c).Get(k)
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

func (c mdCarrier) Set(k, v string) { metadata.MD(c).Set(k, v) }

func (c mdCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

// rpcAttrs builds standard OpenTelemetry rpc.* attributes from "/pkg.Svc/Method".
func rpcAttrs(fullMethod string) []attribute.KeyValue {
	svc, method, _ := strings.Cut(strings.TrimPrefix(fullMethod, "/"), "/")
	return []attribute.KeyValue{
		attribute.String("rpc.system", "grpc"),
		attribute.String("rpc.service", svc),
		attribute.String("rpc.method", method),
	}
}

func extractIncoming(ctx context.Context) context.Context {
	if md, ok := metadata.FromIncomingContext(ctx); ok && len(md) > 0 {
		return obs.Extract(ctx, mdCarrier(md))
	}
	return ctx
}

func injectOutgoing(ctx context.Context) context.Context {
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	obs.Inject(ctx, mdCarrier(md))
	return metadata.NewOutgoingContext(ctx, md)
}

func traceUnaryServer(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	ctx = extractIncoming(ctx)
	ctx, span := obs.StartRPCSpan(ctx, info.FullMethod, trace.SpanKindServer, rpcAttrs(info.FullMethod)...)
	if !span.IsRecording() {
		return handler(ctx, req)
	}
	defer func() {
		obs.EndRPCSpan(span, err)
	}()
	return handler(ctx, req)
}

type tracedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (t tracedStream) Context() context.Context { return t.ctx }

func traceStreamServer(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
	ctx := extractIncoming(ss.Context())
	ctx, span := obs.StartRPCSpan(ctx, info.FullMethod, trace.SpanKindServer, rpcAttrs(info.FullMethod)...)
	if !span.IsRecording() {
		return handler(srv, tracedStream{ServerStream: ss, ctx: ctx})
	}
	defer func() {
		obs.EndRPCSpan(span, err)
	}()
	return handler(srv, tracedStream{ServerStream: ss, ctx: ctx})
}

func traceUnaryClient(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) (err error) {
	ctx, span := obs.StartRPCSpan(ctx, method, trace.SpanKindClient, rpcAttrs(method)...)
	if !span.IsRecording() {
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	ctx = injectOutgoing(ctx)
	defer func() {
		obs.EndRPCSpan(span, err)
	}()
	return invoker(ctx, method, req, reply, cc, opts...)
}

type tracedClientStream struct {
	grpc.ClientStream
	span trace.Span
	once sync.Once
}

func (s *tracedClientStream) finish(err error) {
	s.once.Do(func() {
		if errors.Is(err, io.EOF) {
			err = nil
		}
		obs.EndRPCSpan(s.span, err)
	})
}

func (s *tracedClientStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if err != nil {
		s.finish(err)
	}
	return err
}

func (s *tracedClientStream) SendMsg(m any) error {
	err := s.ClientStream.SendMsg(m)
	if err != nil && !errors.Is(err, io.EOF) {
		s.finish(err)
	}
	return err
}

func traceStreamClient(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	ctx, span := obs.StartRPCSpan(ctx, method, trace.SpanKindClient, rpcAttrs(method)...)
	if !span.IsRecording() {
		return streamer(ctx, desc, cc, method, opts...)
	}
	ctx = injectOutgoing(ctx)
	cs, err := streamer(ctx, desc, cc, method, opts...)
	if err != nil {
		obs.EndRPCSpan(span, err)
		return nil, err
	}
	return &tracedClientStream{ClientStream: cs, span: span}, nil
}
