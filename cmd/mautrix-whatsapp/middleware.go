package main

import (
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/telemetry"
)

// requestIDMiddleware 读写 X-Request-Id，并把请求 ID 注入 request context。
// 注入后访问日志与 OTLP 日志都会带上 request_id。
func requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSpace(r.Header.Get("X-Request-Id"))
		if id == "" {
			id = uuid.NewString()
		}
		w.Header().Set("X-Request-Id", id)
		next.ServeHTTP(w, r.WithContext(telemetry.WithRequestID(r.Context(), id)))
	})
}

// statusRecorder 记录响应状态码，仅用于访问日志与 span 状态。
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(p)
}

// Unwrap 让 http.ResponseController 能继续访问底层 ResponseWriter。
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// accessLogMiddleware 输出结构化访问日志，并补齐 span 的路由名与错误状态。
// 它必须运行在 otelhttp 创建的 span 内部，才能拿到 trace_id/span_id。
func accessLogMiddleware(log zerolog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			recorder := &statusRecorder{ResponseWriter: w}
			next.ServeHTTP(recorder, r)

			ctx := r.Context()
			status := recorder.status
			if status == 0 {
				status = http.StatusOK
			}
			span := trace.SpanFromContext(ctx)
			if span.IsRecording() {
				// 使用路由模板而不是真实路径，避免把动态片段写进 span 名导致高基数。
				span.SetName(r.Method + " " + routeLabel(r.URL.Path))
				span.SetAttributes(attribute.String("http.route", routeLabel(r.URL.Path)))
				// 5xx 标记为服务端错误；4xx 属于客户端问题，不拉高服务端错误率。
				if status >= 500 {
					span.SetStatus(codes.Error, http.StatusText(status))
				}
			}

			event := log.Info()
			if status >= 500 {
				event = log.Error()
			} else if status < 400 && (r.URL.Path == "/_matrix/provision/v3/whoami" || r.URL.Path == "/health") {
				// 自动状态探测和容器健康检查的成功请求量较大，降为 Debug 避免污染 Info 日志。
				event = log.Debug()
			}
			event = event.
				Str("http_method", r.Method).
				Str("http_path", r.URL.Path).
				Int("http_status", status).
				Int64("duration_ms", time.Since(start).Milliseconds()).
				Str("request_id", telemetry.RequestIDFromContext(ctx))
			if traceID, spanID := telemetry.TraceIDsFromContext(ctx); traceID != "" {
				event = event.Str("trace_id", traceID).Str("span_id", spanID)
			}
			// 不记录请求体与请求头，避免把 Token、密钥写进日志系统。
			event.Msg("http request")
		})
	}
}

// routeLabel 把路径归一化为低基数路由名。
func routeLabel(path string) string {
	switch {
	case path == "/health":
		return "/health"
	case strings.HasPrefix(path, "/_matrix/provision/"):
		return "/_matrix/provision/*"
	default:
		return path
	}
}
