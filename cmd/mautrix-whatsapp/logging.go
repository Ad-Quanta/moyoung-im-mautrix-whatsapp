package main

import (
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"github.com/rs/zerolog"
	"go.mau.fi/zeroconfig"

	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/telemetry"
)

// buildLogger 按 zeroconfig 的语义构建日志器，并在启用遥测时追加 OTLP 出口。
//
// 与 zeroconfig.Config.Compile 的差异：
//  1. 全局 min_level 下沉到每个本地 writer，本地 stdout/file 的过滤行为与原实现一致；
//  2. 不调用 logger.Level()，否则 info/debug 日志在进入 writer 前就被丢弃，OTLP 无法收到全量日志；
//  3. 只在 MultiLevelWriter 末尾追加一个 OTLP sink，避免多 writer 场景重复推送。
func buildLogger(cfg zeroconfig.Config, rt *telemetry.Runtime) (*zerolog.Logger, error) {
	localLevel := localLogLevelFromEnv()
	if localLevel == zerolog.Disabled {
		nop := zerolog.Nop()
		return &nop, nil
	}

	writers := make([]io.Writer, 0, len(cfg.Writers)+1)
	for i, wc := range cfg.Writers {
		writer, err := wc.Compile()
		if err != nil {
			return nil, fmt.Errorf("failed to parse config for writer #%d: %w", i+1, err)
		}
		// 本地日志级别统一由根目录 .env 的 LOG_STDOUT_LEVEL 控制。
		writer = zeroconfig.MinMaxLevelWriter(writer, localLevel, zerolog.NoLevel)
		writers = append(writers, writer)
	}
	if sink := telemetry.NewZerologSink(rt); sink != nil {
		writers = append(writers, sink)
	}

	with := zerolog.New(zerolog.MultiLevelWriter(writers...)).With()
	if cfg.Timestamp == nil || *cfg.Timestamp {
		with = with.Timestamp()
	}
	if cfg.Caller {
		with = with.Caller()
	}
	if len(cfg.Metadata) > 0 {
		keys := make([]string, 0, len(cfg.Metadata))
		for key := range cfg.Metadata {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			with = with.Interface(key, cfg.Metadata[key])
		}
	}
	logger := with.Logger()
	// 注意：这里刻意不调用 logger.Level(cfg.MinLevel)，等级过滤已经下沉到 writer。
	return &logger, nil
}

// buildFallbackLogger 在配置未声明 writers 时复用原行为：写 stderr，并追加 OTLP 出口。
func buildFallbackLogger(rt *telemetry.Runtime) *zerolog.Logger {
	localLevel := localLogLevelFromEnv()
	writer := zeroconfig.WriterConfig{Type: zeroconfig.WriterTypeStdout, Format: zeroconfig.LogFormatPrettyColored}
	local, err := writer.Compile()
	if err != nil {
		local = os.Stdout
	}
	local = zeroconfig.MinMaxLevelWriter(local, localLevel, zerolog.NoLevel)
	writers := []io.Writer{local}
	if sink := telemetry.NewZerologSink(rt); sink != nil {
		writers = append(writers, sink)
	}
	logger := zerolog.New(zerolog.MultiLevelWriter(writers...)).With().Timestamp().Logger()
	return &logger
}

// localLogLevelFromEnv 统一读取根目录 .env 中的 LOG_STDOUT_LEVEL。
// OTLP 使用 LOG_OTLP_LEVEL 单独过滤，两个出口互不影响。
func localLogLevelFromEnv() zerolog.Level {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("LOG_STDOUT_LEVEL"))) {
	case "off", "none", "disabled":
		return zerolog.Disabled
	case "debug":
		return zerolog.DebugLevel
	case "warn", "warning":
		return zerolog.WarnLevel
	case "error":
		return zerolog.ErrorLevel
	case "", "info":
		return zerolog.InfoLevel
	default:
		return zerolog.InfoLevel
	}
}
