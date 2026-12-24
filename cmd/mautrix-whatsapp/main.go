package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/database"
	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/inbox"
	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/inboxhttp"
	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/inboxservice"
	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/telemetry"
	"github.com/rs/zerolog"
	"go.mau.fi/util/exzerolog"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// 版本信息由构建工具写入，二进制名仍可用于现有镜像构建脚本。
var Tag, Commit, BuildTime = "unknown", "unknown", "unknown"

// main 只负责把 run 的退出码交给操作系统。
// 退出码必须在 run 内部完成遥测 flush 之后才返回，避免异步日志在进程退出时丢失。
func main() {
	os.Exit(run())
}

// run 解析参数并启动 WhatsApp Inbox；返回码 0 表示正常退出，非 0 表示启动或运行失败。
func run() int {
	var configPath string
	flag.StringVar(&configPath, "config", "config.yaml", "WhatsApp Inbox 配置文件")
	flag.StringVar(&configPath, "c", "config.yaml", "WhatsApp Inbox 配置文件")
	version := flag.Bool("version", false, "显示版本")
	flag.Parse()
	// -version 只打印版本号，不初始化遥测，避免额外输出污染脚本解析结果。
	if *version {
		fmt.Printf("WhatsApp Inbox %s (%s, %s)\n", Tag, Commit, BuildTime)
		return 0
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// 遥测必须在读取配置之前初始化：配置文件损坏时也要能把启动错误推送到 OTLP。
	rt := telemetry.New()
	defer func() {
		// 业务资源已在 runInbox 返回前关闭，这里只做最后的遥测 flush，限时 5 秒避免拖住退出。
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		if err := rt.Shutdown(shutdownCtx); err != nil {
			fmt.Fprintf(os.Stderr, "关闭 OTLP 遥测: %v\n", err)
		}
	}()

	if err := runInbox(ctx, configPath, rt); err != nil {
		// 本地 stderr 保持原样，同时把启动/运行错误额外推送到 OTLP。
		fmt.Fprintln(os.Stderr, err)
		rt.EmitError(context.Background(), err.Error())
		return 1
	}
	return 0
}

// runInbox 组装日志、数据库、WhatsApp 会话与 HTTP 服务。
// rt 用于给本地日志追加 OTLP 出口，并给 HTTP 请求补充链路和请求级日志。
func runInbox(ctx context.Context, path string, rt *telemetry.Runtime) error {
	cfg, err := loadInboxConfig(path)
	if err != nil {
		return fmt.Errorf("读取 WhatsApp Inbox 配置: %w", err)
	}
	var log zerolog.Logger
	if len(cfg.Logging.Writers) > 0 {
		configured, logErr := buildLogger(cfg.Logging, rt)
		if logErr != nil {
			return fmt.Errorf("初始化日志: %w", logErr)
		}
		log = *configured
	} else {
		// 未声明 writers 时保持原行为：写 stderr，同时追加 OTLP 出口。
		log = *buildFallbackLogger(rt)
	}
	exzerolog.SetupDefaults(&log)
	db, err := database.Open(ctx, path, cfg.Database.Config, log)
	if err != nil {
		return err
	}
	defer db.Close()
	if err = database.MigrateInbox(ctx, db); err != nil {
		return err
	}
	cfg.Network.applyDeviceProfile()
	prepareWhatsAppVersion(ctx, db, log)
	inboxSink, err := inbox.NewDatabaseSink(db, cfg.Network.Inbox.Schema)
	if err != nil {
		return fmt.Errorf("初始化 Inbox 数据库写入器: %w", err)
	}
	manager := inboxservice.NewManager(ctx, db, "", log, cfg.Network.sessionConfig(), inboxSink)
	defer manager.Stop()
	if err = manager.Start(ctx); err != nil {
		return fmt.Errorf("启动 WhatsApp Inbox: %w", err)
	}
	provision := inboxhttp.New(manager, cfg.httpConfig())
	defer provision.Close()
	// 中间件顺序：请求 ID 最外层生成并注入，otelhttp 在其内部创建 span，
	// 访问日志运行在 span 内，因此能同时拿到 request_id 与 trace_id/span_id。
	base := inboxHandler(provision.Handler())
	traced := otelhttp.NewHandler(accessLogMiddleware(log)(base), "whatsapp-inbox-http")
	handler := requestIDMiddleware(traced)
	addr := cfg.Listen
	server := &http.Server{
		Addr: addr, Handler: handler, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 90 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("监听 WhatsApp Inbox: %w", err)
	}
	result := make(chan error, 1)
	go func() { result <- server.Serve(listener) }()
	log.Info().Str("listen", addr).Msg("WhatsApp Inbox HTTP is ready")
	select {
	case err = <-result:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		provision.Close()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err = server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			return fmt.Errorf("停止 WhatsApp Inbox HTTP: %w", err)
		}
	}
	return nil
}

// inboxHandler 只挂载 Inbox 业务路由和健康检查。保留 Router 已使用的路径前缀。
func inboxHandler(provision http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.Handle("/_matrix/provision/", provision)
	return mux
}
