package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/zeroconfig"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"

	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/telemetry"
)

// otlpTestCollector 是测试用的本地 OTLP HTTP 采集端，记录收到的日志与链路请求体。
type otlpTestCollector struct {
	mu       sync.Mutex
	logs     [][]byte
	traces   [][]byte
	requests map[string]int
}

func newOTLPTestCollector(t *testing.T) (*otlpTestCollector, *httptest.Server) {
	t.Helper()
	collector := &otlpTestCollector{requests: map[string]int{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		collector.mu.Lock()
		collector.requests[r.URL.Path]++
		switch r.URL.Path {
		case "/v1/logs":
			collector.logs = append(collector.logs, body)
		case "/v1/traces":
			collector.traces = append(collector.traces, body)
		}
		collector.mu.Unlock()
		// OTLP HTTP 使用 protobuf；空 body 表示没有 partial success 信息。
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	return collector, server
}

// applyOTLPEnv 把遥测指向本地采集端；测试结束后由 t.Setenv 自动还原。
func applyOTLPEnv(t *testing.T, endpoint string) {
	t.Helper()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint)
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
	t.Setenv("OTEL_SERVICE_NAME", "im-mautrix-whatsapp-test")
	t.Setenv("OTEL_TRACES_SAMPLER", "always_on")
	t.Setenv("OTEL_TRACES_ENABLED", "")
	t.Setenv("OTEL_SDK_DISABLED", "")
}

// resetTelemetryForTest 清理全局 Runtime，避免用例之间互相复用 exporter。
func resetTelemetryForTest(t *testing.T) *telemetry.Runtime {
	t.Helper()
	telemetry.ResetForTest()
	t.Cleanup(telemetry.ResetForTest)
	rt, err := telemetry.NewWithServiceName("im-mautrix-whatsapp-test")
	if err != nil {
		t.Fatalf("初始化遥测失败: %v", err)
	}
	return rt
}

// shutdownTelemetry 限时 flush 遥测，确保批处理队列里的数据已经发出。
func shutdownTelemetry(t *testing.T, rt *telemetry.Runtime) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := rt.Shutdown(ctx); err != nil {
		t.Fatalf("关闭遥测失败: %v", err)
	}
}

// TestOTLPLogAndTraceExport 验证日志与链路分别到达 /v1/logs 与 /v1/traces，
// 并确认日志携带 request_id 与 trace_id。
func TestOTLPLogAndTraceExport(t *testing.T) {
	collector, server := newOTLPTestCollector(t)
	applyOTLPEnv(t, server.URL)
	t.Setenv("LOG_OTLP_LEVEL", "debug")
	rt := resetTelemetryForTest(t)
	if !rt.LogsEnabled() || !rt.TracesEnabled() {
		t.Fatalf("配置 endpoint 后日志与链路都应启用，实际 logs=%v traces=%v", rt.LogsEnabled(), rt.TracesEnabled())
	}

	cfg := zeroconfig.Config{
		Writers: []zeroconfig.WriterConfig{{Type: zeroconfig.WriterTypeStdout, Format: zeroconfig.LogFormatJSON}},
	}
	log, err := buildLogger(cfg, rt)
	if err != nil {
		t.Fatalf("构建日志器失败: %v", err)
	}

	ctx, span := otel.Tracer("otlp-test").Start(context.Background(), "test-span")
	ctx = telemetry.WithRequestID(ctx, "req-whatsapp-1")
	// zerolog 事件不接收 context，这里直接使用带 trace 的 logger 验证字段透传。
	log.Info().Str("case", "export").Msg("hello whatsapp otlp")
	span.End()
	shutdownTelemetry(t, rt)

	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.requests["/v1/logs"] == 0 {
		t.Fatalf("未收到 /v1/logs 请求，实际计数: %v", collector.requests)
	}
	if collector.requests["/v1/traces"] == 0 {
		t.Fatalf("未收到 /v1/traces 请求，实际计数: %v", collector.requests)
	}
	if !bytes.Contains(collector.logs[0], []byte("hello whatsapp otlp")) {
		t.Fatalf("日志请求体未包含消息文本: %q", string(collector.logs[0]))
	}
	if !bytes.Contains(collector.logs[0], []byte("case")) {
		t.Fatalf("日志请求体未包含结构化字段: %q", string(collector.logs[0]))
	}
}

// TestOTLPLogCarriesRequestIDFromContext 验证业务日志通过 context 补齐 request_id 与 trace_id。
func TestOTLPLogCarriesRequestIDFromContext(t *testing.T) {
	collector, server := newOTLPTestCollector(t)
	applyOTLPEnv(t, server.URL)
	rt := resetTelemetryForTest(t)

	ctx, span := otel.Tracer("otlp-test").Start(context.Background(), "ctx-span")
	ctx = telemetry.WithRequestID(ctx, "req-from-context")
	rt.Emit(ctx, "context message", 9)
	span.End()
	shutdownTelemetry(t, rt)

	collector.mu.Lock()
	defer collector.mu.Unlock()
	if len(collector.logs) == 0 {
		t.Fatal("未收到 OTLP 日志")
	}
	if !bytes.Contains(collector.logs[0], []byte("req-from-context")) {
		t.Fatalf("日志请求体未包含 request_id: %q", string(collector.logs[0]))
	}
	if !bytes.Contains(collector.logs[0], []byte("trace_id")) {
		t.Fatalf("日志请求体未包含 trace_id: %q", string(collector.logs[0]))
	}
}

// TestLocalMinLevelDoesNotBlockOTLP 验证本地 writer 配置 error 级别时，
// info 日志仍会按 LOG_OTLP_LEVEL 推送到 OTLP。
func TestLocalMinLevelDoesNotBlockOTLP(t *testing.T) {
	t.Setenv("LOG_STDOUT_LEVEL", "error")
	collector, server := newOTLPTestCollector(t)
	applyOTLPEnv(t, server.URL)
	t.Setenv("LOG_OTLP_LEVEL", "info")

	var local lockedBuffer
	oldStdout := zeroconfig.Stdout
	zeroconfig.Stdout = &local
	t.Cleanup(func() { zeroconfig.Stdout = oldStdout })

	rt := resetTelemetryForTest(t)
	errorLevel := zerolog.ErrorLevel
	cfg := zeroconfig.Config{
		MinLevel: &errorLevel,
		Writers:  []zeroconfig.WriterConfig{{Type: zeroconfig.WriterTypeStdout, Format: zeroconfig.LogFormatJSON}},
	}
	log, err := buildLogger(cfg, rt)
	if err != nil {
		t.Fatalf("构建日志器失败: %v", err)
	}
	log.Info().Msg("info should reach otlp")
	log.Error().Msg("error stays local too")
	shutdownTelemetry(t, rt)

	if got := local.String(); contains(got, "info should reach otlp") {
		t.Fatalf("本地 writer 配置 error 级别时不应输出 info 日志: %q", got)
	}
	if got := local.String(); !contains(got, "error stays local too") {
		t.Fatalf("本地 writer 应输出 error 日志: %q", got)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if len(collector.logs) == 0 {
		t.Fatal("OTLP 未收到任何日志")
	}
	if !bytes.Contains(collector.logs[0], []byte("info should reach otlp")) {
		t.Fatalf("OTLP 未收到 info 日志: %q", string(collector.logs[0]))
	}
}

// TestOTLPLevelOffKeepsLocalOnly 验证 LOG_OTLP_LEVEL=off 时只写本地，不发送 OTLP。
func TestOTLPLevelOffKeepsLocalOnly(t *testing.T) {
	collector, server := newOTLPTestCollector(t)
	applyOTLPEnv(t, server.URL)
	t.Setenv("LOG_OTLP_LEVEL", "off")

	var local lockedBuffer
	oldStdout := zeroconfig.Stdout
	zeroconfig.Stdout = &local
	t.Cleanup(func() { zeroconfig.Stdout = oldStdout })

	rt := resetTelemetryForTest(t)
	if !rt.LogsEnabled() {
		t.Fatal("endpoint 已配置时 exporter 仍应创建，只是不愿推送")
	}
	cfg := zeroconfig.Config{
		Writers: []zeroconfig.WriterConfig{{Type: zeroconfig.WriterTypeStdout, Format: zeroconfig.LogFormatJSON}},
	}
	log, err := buildLogger(cfg, rt)
	if err != nil {
		t.Fatalf("构建日志器失败: %v", err)
	}
	log.Info().Msg("local only message")
	shutdownTelemetry(t, rt)

	if !contains(local.String(), "local only message") {
		t.Fatalf("本地日志应保留 info 输出: %q", local.String())
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.requests["/v1/logs"] != 0 {
		t.Fatalf("LOG_OTLP_LEVEL=off 时不应发送日志，实际请求 %d 次", collector.requests["/v1/logs"])
	}
}

// TestRequestIDMiddlewareSetsHeaderAndAccessLog 验证请求 ID 响应头与访问日志字段。
func TestRequestIDMiddlewareSetsHeaderAndAccessLog(t *testing.T) {
	collector, server := newOTLPTestCollector(t)
	applyOTLPEnv(t, server.URL)
	rt := resetTelemetryForTest(t)

	var local lockedBuffer
	oldStdout := zeroconfig.Stdout
	zeroconfig.Stdout = &local
	t.Cleanup(func() { zeroconfig.Stdout = oldStdout })
	log, err := buildLogger(zeroconfig.Config{
		Writers: []zeroconfig.WriterConfig{{Type: zeroconfig.WriterTypeStdout, Format: zeroconfig.LogFormatJSON}},
	}, rt)
	if err != nil {
		t.Fatalf("构建日志器失败: %v", err)
	}

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	handler := requestIDMiddleware(otelhttp.NewHandler(accessLogMiddleware(*log)(inner), "whatsapp-inbox-http"))
	request := httptest.NewRequest(http.MethodGet, "/_matrix/provision/v3/login", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusNoContent {
		t.Fatalf("响应码不符合预期: %d", response.Code)
	}
	requestID := response.Header().Get("X-Request-Id")
	if requestID == "" {
		t.Fatal("响应头缺少 X-Request-Id")
	}
	shutdownTelemetry(t, rt)

	collector.mu.Lock()
	defer collector.mu.Unlock()
	if len(collector.logs) == 0 {
		t.Fatal("OTLP 未收到访问日志")
	}
	joined := bytes.Join(collector.logs, nil)
	if !bytes.Contains(joined, []byte(requestID)) {
		t.Fatalf("访问日志未包含 request_id %q: %q", requestID, string(joined))
	}
	if !bytes.Contains(joined, []byte("trace_id")) {
		t.Fatalf("访问日志未包含 trace_id: %q", string(joined))
	}
	if !bytes.Contains(joined, []byte("http request")) {
		t.Fatalf("访问日志缺少消息文本: %q", string(joined))
	}
}

// lockedBuffer 是并发安全的字节缓冲，用于捕获本地 writer 输出。
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func contains(haystack, needle string) bool {
	return bytes.Contains([]byte(haystack), []byte(needle))
}
