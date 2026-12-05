package tracing

// Added by mesh-bench/dsb (not upstream): the trace context in Zipkin's B3 headers.
//
// Jaeger's own header (uber-trace-id) is not read by the mesh proxies. Linkerd's proxy emits a
// span only for a request that carries a sampled B3 or W3C context, so with HR_TRACE_B3=1 the
// services propagate x-b3-traceid / x-b3-spanid / x-b3-parentspanid / x-b3-sampled instead.

import (
	"strings"

	opentracing "github.com/opentracing/opentracing-go"
	jaeger "github.com/uber/jaeger-client-go"
)

type b3 struct{}

func (b3) Inject(ctx jaeger.SpanContext, carrier interface{}) error {
	w, ok := carrier.(opentracing.TextMapWriter)
	if !ok {
		return opentracing.ErrInvalidCarrier
	}
	w.Set("x-b3-traceid", ctx.TraceID().String())
	w.Set("x-b3-spanid", ctx.SpanID().String())
	if p := ctx.ParentID(); p != 0 {
		w.Set("x-b3-parentspanid", p.String())
	}
	if ctx.IsSampled() {
		w.Set("x-b3-sampled", "1")
	} else {
		w.Set("x-b3-sampled", "0")
	}
	return nil
}

func (b3) Extract(carrier interface{}) (jaeger.SpanContext, error) {
	r, ok := carrier.(opentracing.TextMapReader)
	if !ok {
		return jaeger.SpanContext{}, opentracing.ErrInvalidCarrier
	}
	var (
		tid      jaeger.TraceID
		sid, pid jaeger.SpanID
		sampled  bool
		found    bool
	)
	err := r.ForeachKey(func(k, v string) error {
		var e error
		switch strings.ToLower(k) {
		case "x-b3-traceid":
			tid, e = jaeger.TraceIDFromString(v)
			found = e == nil
		case "x-b3-spanid":
			sid, e = jaeger.SpanIDFromString(v)
		case "x-b3-parentspanid":
			pid, e = jaeger.SpanIDFromString(v)
		case "x-b3-sampled":
			sampled = v == "1" || v == "true"
		}
		return e
	})
	if err != nil {
		return jaeger.SpanContext{}, err
	}
	if !found || sid == 0 {
		return jaeger.SpanContext{}, opentracing.ErrSpanContextNotFound
	}
	return jaeger.NewSpanContext(tid, sid, pid, sampled, nil), nil
}
