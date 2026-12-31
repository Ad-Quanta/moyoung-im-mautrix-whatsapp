package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/inbox"
	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/inboxhttp"
	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/inboxservice"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waWa6"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/zeroconfig"
)

const (
	defaultWhatsAppListen = "0.0.0.0:29318"
	defaultOSName         = "Chrome"
	defaultBrowserName    = "chrome"
	defaultInboxSchema    = "whatsapp_inbox"
	defaultBridgeSchema   = "whatsapp_bridge"
)

// inboxConfig 是 WhatsApp 独立服务配置。部署参数统一来自根目录 .env，固定行为使用代码默认值。
type inboxConfig struct {
	Listen       string
	Database     databaseConfig
	Logging      zeroconfig.Config
	Provisioning struct {
		FailOnWebAuthn bool
	}
	Bridge struct {
		Permissions map[string]loginPermission
	}
	Network networkConfig
}

type databaseConfig struct {
	dbutil.Config
	Schema string
}

type networkConfig struct {
	OSName                string
	BrowserName           string
	Proxy                 string
	GetProxyURL           string
	ProxyOnlyLogin        bool
	EnableStatusBroadcast bool
	UseRetryStore         bool
	ForceActiveReceipts   bool
	RecoveryConcurrency   int
	MaxConnectFailures    int
	PairingConcurrency    int
	Inbox                 struct{ Schema string }
}

type loginPermission struct {
	Login     bool
	MaxLogins int
}

// loadInboxConfig 从环境变量加载配置，保留 path 参数以兼容旧调用方，但不再读取 YAML 文件。
func loadInboxConfig(_ ...string) (*inboxConfig, error) {
	cfg := &inboxConfig{
		Listen: defaultWhatsAppListen,
		Network: networkConfig{
			OSName:                defaultOSName,
			BrowserName:           defaultBrowserName,
			EnableStatusBroadcast: false,
			UseRetryStore:         false,
			ForceActiveReceipts:   false,
			RecoveryConcurrency:   5,
			MaxConnectFailures:    5,
			PairingConcurrency:    100,
		},
	}
	cfg.Database.Schema = defaultBridgeSchema
	cfg.Network.Inbox.Schema = defaultInboxSchema
	cfg.Bridge.Permissions = map[string]loginPermission{"*": {Login: true}}
	if err := applyEnvironmentOverrides(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

// applyEnvironmentOverrides 从根目录 .env 读取可按部署环境调整的参数。
func applyEnvironmentOverrides(cfg *inboxConfig) error {
	if value := strings.TrimSpace(os.Getenv("WHATSAPP_RECOVERY_CONNECT_CONCURRENCY")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("WHATSAPP_RECOVERY_CONNECT_CONCURRENCY 无效: %w", err)
		}
		cfg.Network.RecoveryConcurrency = parsed
	}
	if value := strings.TrimSpace(os.Getenv("WHATSAPP_MAX_CONNECT_FAILURES_BEFORE_LOGOUT")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("WHATSAPP_MAX_CONNECT_FAILURES_BEFORE_LOGOUT 无效: %w", err)
		}
		cfg.Network.MaxConnectFailures = parsed
	}
	if value := strings.TrimSpace(os.Getenv("WHATSAPP_PAIRING_CONNECT_CONCURRENCY")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("WHATSAPP_PAIRING_CONNECT_CONCURRENCY 无效: %w", err)
		}
		cfg.Network.PairingConcurrency = parsed
	}
	if value := strings.TrimSpace(os.Getenv("WHATSAPP_INBOX_SCHEMA")); value != "" {
		cfg.Network.Inbox.Schema = value
	}
	if value := strings.TrimSpace(os.Getenv("WHATSAPP_BRIDGE_SCHEMA")); value != "" {
		cfg.Database.Schema = value
	}
	if value := strings.TrimSpace(os.Getenv("WHATSAPP_DB_MAX_OPEN_CONNS")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("WHATSAPP_DB_MAX_OPEN_CONNS 无效: %w", err)
		}
		cfg.Database.MaxOpenConns = parsed
	}
	if value := strings.TrimSpace(os.Getenv("WHATSAPP_DB_MAX_IDLE_CONNS")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("WHATSAPP_DB_MAX_IDLE_CONNS 无效: %w", err)
		}
		cfg.Database.MaxIdleConns = parsed
	}
	if value := strings.TrimSpace(os.Getenv("WHATSAPP_PROXY")); value != "" {
		if _, err := url.Parse(value); err != nil {
			return fmt.Errorf("WHATSAPP_PROXY 无效: %w", err)
		}
		cfg.Network.Proxy = value
	}
	if value := strings.TrimSpace(os.Getenv("WHATSAPP_GET_PROXY_URL")); value != "" {
		cfg.Network.GetProxyURL = value
	}
	return nil
}

func (cfg *inboxConfig) httpConfig() inboxhttp.Config {
	return inboxhttp.Config{FailOnWebAuthn: cfg.Provisioning.FailOnWebAuthn, LoginPermission: cfg.loginPermission, ContactName: cfg.contactName}
}

// contactName 按固定业务规则生成联系人名称，避免把展示逻辑放在部署配置中。
func (cfg *inboxConfig) contactName(contact inboxservice.Contact) (string, error) {
	info, phone := contact.Info, contact.Phone
	if info.RedactedPhone == "" && phone != "" {
		info.RedactedPhone = phone
		if len(phone) > 4 {
			info.RedactedPhone = phone[:2] + strings.Repeat("∙", len(phone)-4) + phone[len(phone)-2:]
		}
	}
	if info.FullName != "" && info.PushName != "" && info.FullName != info.PushName {
		return info.FullName + " (" + info.PushName + ") (WA)", nil
	}
	name := info.FullName
	if name == "" {
		name = info.PushName
	}
	if name == "" {
		name = info.BusinessName
	}
	if name == "" {
		name = phone
	}
	if name == "" {
		name = info.RedactedPhone
	}
	if name == "" {
		name = "Unknown user"
	}
	return name + " (WA)", nil
}

func (cfg *inboxConfig) loginPermission(owner string) (bool, int) {
	permissions := cfg.Bridge.Permissions
	if permissions == nil {
		return true, 0
	}
	if p, ok := permissions[owner]; ok {
		return p.Login, p.MaxLogins
	}
	if strings.HasPrefix(owner, "@") {
		if _, domain, ok := strings.Cut(owner, ":"); ok {
			if p, ok := permissions[domain]; ok {
				return p.Login, p.MaxLogins
			}
		}
	}
	p := permissions["*"]
	return p.Login, p.MaxLogins
}

// applyDeviceProfile 在启动连接前设置 WhatsMeow 的设备标识，始终关闭历史同步请求。
func (cfg networkConfig) applyDeviceProfile() {
	store.DeviceProps.Os = new(cfg.OSName)
	store.DeviceProps.RequireFullSync = new(false)
	if id, ok := waCompanionReg.DeviceProps_PlatformType_value[strings.ToUpper(cfg.BrowserName)]; ok {
		store.DeviceProps.PlatformType = waCompanionReg.DeviceProps_PlatformType(id).Enum()
	}
}

func (cfg networkConfig) sessionConfig() inboxservice.Config {
	return inboxservice.Config{
		UseRetryMessageStore: cfg.UseRetryStore, ForceActiveReceipts: cfg.ForceActiveReceipts,
		RecoveryConcurrency: cfg.RecoveryConcurrency, MaxConnectFailures: cfg.MaxConnectFailures, PairingConcurrency: cfg.PairingConcurrency,
		LiveEvents:      inbox.LiveEventOptions{EnableStatusBroadcast: cfg.EnableStatusBroadcast, DisableNewsletter: store.BaseClientPayload.GetUserAgent().GetPlatform() == waWa6.ClientPayload_UserAgent_MACOS},
		ConfigureClient: cfg.configureClient,
	}
}

var proxyClient = &http.Client{Timeout: 30 * time.Second}

// configureClient 复用部署中的静态代理或按连接用途获取动态代理。
func (cfg networkConfig) configureClient(ctx context.Context, client *whatsmeow.Client, pairing bool) error {
	if cfg.ProxyOnlyLogin && !pairing {
		return nil
	}
	proxy := cfg.Proxy
	if cfg.GetProxyURL != "" {
		endpoint, err := url.Parse(cfg.GetProxyURL)
		if err != nil {
			return fmt.Errorf("解析动态代理地址: %w", err)
		}
		reason := "connect"
		if pairing {
			reason = "login"
		}
		query := endpoint.Query()
		query.Set("reason", reason)
		endpoint.RawQuery = query.Encode()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
		if err != nil {
			return err
		}
		req.Header.Set("User-Agent", "WhatsApp Inbox")
		resp, err := proxyClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("动态代理返回 HTTP %d", resp.StatusCode)
		}
		var result struct {
			ProxyURL string `json:"proxy_url"`
		}
		if err = json.NewDecoder(resp.Body).Decode(&result); err != nil {
			return err
		}
		proxy = result.ProxyURL
	}
	if proxy == "" {
		return nil
	}
	return client.SetProxyAddress(proxy, whatsmeow.SetProxyOptions{OnlyLogin: cfg.ProxyOnlyLogin, NoMedia: cfg.ProxyOnlyLogin})
}
