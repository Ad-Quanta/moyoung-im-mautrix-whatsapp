package main

import (
	"fmt"
	"io"
	"os"
	"sort"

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
	if cfg.MinLevel != nil && *cfg.MinLevel == zerolog.Disabled {
		nop := zerolog.Nop()
		return &nop, nil
	}

	writers := make([]io.Writer, 0, len(cfg.Writers)+1)
	for i, wc := range cfg.Writers {
		writer, err := wc.Compile()
		if err != nil {
			return nil, fmt.Errorf("failed to parse config for writer #%d: %w", i+1, err)
		}
		// 把全局 min_level 放到 writer 层：本地输出保持原有等级过滤。
		if cfg.MinLevel != nil {
			writer = zeroconfig.MinMaxLevelWriter(writer, *cfg.MinLevel, zerolog.NoLevel)
		}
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
	writers := []io.Writer{os.Stderr}
	if sink := telemetry.NewZerologSink(rt); sink != nil {
		writers = append(writers, sink)
	}
	logger := zerolog.New(zerolog.MultiLevelWriter(writers...)).With().Timestamp().Logger()
	return &logger
}
