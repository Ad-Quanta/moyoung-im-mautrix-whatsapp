package inboxservice

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/inbox"
	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/inboxsession"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// State 沿用 Router 识别的状态值。
type State string

const (
	StateConnecting          State = "CONNECTING"
	StateConnected           State = "CONNECTED"
	StateTransientDisconnect State = "TRANSIENT_DISCONNECT"
	StateBadCredentials      State = "BAD_CREDENTIALS"
	StateUnknownError        State = "UNKNOWN_ERROR"
	StateLoggedOut           State = "LOGGED_OUT"
	StateStopped             State = "STOPPED"
)

// Status 保存可并发读取的原生连接状态。
type Status struct {
	StateEvent State  `json:"state_event"`
	Timestamp  int64  `json:"timestamp"`
	Error      string `json:"error,omitempty"`
}

// Snapshot 返回旧登录资料和当前会话状态，供 HTTP 层组装 Router 响应。
type Snapshot struct {
	LoginID       string
	RemoteName    string
	RemoteProfile json.RawMessage
	Status        Status
}

type session struct {
	record            *inboxsession.LoginRecord
	metadata          inboxsession.UserLoginMetadata
	metadataErr       error
	state             atomic.Pointer[Status]
	connectFailures   atomic.Int32
	autoLogoutStarted atomic.Bool
	reconnectPending  atomic.Bool
	// run 的替换由 Manager 的同一登录锁保护，事件闭包只访问创建时捕获的 run。
	run *connection
}

type connection struct {
	loginID      string
	connectionID string
	queuedAt     time.Time
	ctx          context.Context
	cancel       context.CancelFunc
	dialDone     chan struct{}
	client       atomic.Pointer[whatsmeow.Client]
	handlerID    uint32
	live         *inbox.LiveEvents
	media        *inbox.MediaRetry
	ownLID       atomic.Pointer[types.JID]
}

func newSession(record *inboxsession.LoginRecord) *session {
	s := &session{record: record}
	s.metadataErr = json.Unmarshal(record.Metadata, &s.metadata)
	s.setState(StateConnecting, "")
	return s
}

func (s *session) snapshot() Snapshot {
	return Snapshot{LoginID: s.record.ID, RemoteName: s.record.RemoteName,
		RemoteProfile: copyJSON(s.record.RemoteProfile), Status: *s.state.Load()}
}

func (s *session) setState(state State, code string) {
	s.state.Store(&Status{StateEvent: state, Error: code, Timestamp: time.Now().Unix()})
}

func (s *session) connectedClient() *whatsmeow.Client {
	if s.run == nil {
		return nil
	}
	client := s.run.client.Load()
	if client != nil && client.IsLoggedIn() {
		return client
	}
	return nil
}

func (m *Manager) connect(s *session, recovery bool) {
	m.scheduleReconnect(s, 0)
}

// scheduleReconnect 将所有连接请求放入统一队列，避免 WhatsMeow 各自并发重连。
func (m *Manager) scheduleReconnect(s *session, delay time.Duration) {
	if s == nil || s.autoLogoutStarted.Load() || m.ctx.Err() != nil {
		return
	}
	if !s.reconnectPending.CompareAndSwap(false, true) {
		return
	}
	queue := m.recoveryQueue
	if queue == nil {
		s.reconnectPending.Store(false)
		return
	}
	enqueue := func() {
		select {
		case queue <- s:
		case <-m.ctx.Done():
			s.reconnectPending.Store(false)
		}
	}
	if delay <= 0 {
		enqueue()
		return
	}
	go func() {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
			enqueue()
		case <-m.ctx.Done():
			s.reconnectPending.Store(false)
		}
	}()
}

// connectNow 由统一连接 worker 调用，单个账号的旧连接会先被安全停止。
func (m *Manager) connectNow(s *session) {
	defer func() {
		if recovered := recover(); recovered != nil {
			m.log.Error().Interface("panic", recovered).Str("login_id", s.record.ID).Msg("WhatsApp 连接任务异常")
		}
	}()
	s.stop()
	ctx, cancel := context.WithCancel(m.ctx)
	run := &connection{loginID: s.record.ID, connectionID: uuid.NewString(), queuedAt: time.Now(), ctx: ctx, cancel: cancel, dialDone: make(chan struct{})}
	s.run = run
	s.setState(StateConnecting, "")
	m.runDial(s, run)
}

// runDial 统一记录连接耗时、队列等待时间、当前执行数和队列长度。
func (m *Manager) runDial(s *session, run *connection) {
	started := time.Now()
	active := m.recoveryActive.Add(1)
	queueWait := started.Sub(run.queuedAt)
	defer func() {
		activeAfter := m.recoveryActive.Add(-1)
		m.log.Info().
			Str("connection_id", run.connectionID).
			Str("login_id", run.loginID).
			Int64("reconnect_duration_ms", time.Since(started).Milliseconds()).
			Int64("reconnect_queue_wait_ms", queueWait.Milliseconds()).
			Int("reconnect_active", int(activeAfter)).
			Int("reconnect_queue_length", m.recoveryQueueLength()).
			Msg("WhatsApp 重连任务完成")
	}()
	m.log.Info().
		Str("connection_id", run.connectionID).
		Str("login_id", run.loginID).
		Int64("reconnect_queue_wait_ms", queueWait.Milliseconds()).
		Int("reconnect_active", int(active)).
		Int("reconnect_queue_length", m.recoveryQueueLength()).
		Msg("WhatsApp 重连任务开始")
	m.dial(s, run)
}

func runID(run *connection) string {
	if run == nil {
		return ""
	}
	return run.connectionID
}

func (m *Manager) dial(s *session, run *connection) {
	defer close(run.dialDone)
	log := m.log.With().Str("login_id", s.record.ID).Logger()
	if s.metadataErr != nil {
		log.Err(s.metadataErr).Msg("无法解析 WhatsApp 登录记录")
		m.recordConnectFailure(s, run, s.metadataErr, "wa-invalid-login-metadata")
		return
	}
	ownJID, device, err := inboxsession.RestoreDevice(run.ctx, s.record.ID, &s.metadata, m.devices.GetDevice)
	if err != nil {
		log.Err(err).Msg("无法读取 WhatsApp 设备")
		m.recordConnectFailure(s, run, err, "wa-device-restore-failed")
		return
	}
	if device == nil {
		m.recordConnectFailure(s, run, errors.New("WhatsApp device is not logged in"), "wa-not-logged-in")
		return
	}
	client := m.newClient(s, run.ctx, log, device)
	if m.config.ConfigureClient != nil {
		if err = m.config.ConfigureClient(run.ctx, client, false); err != nil {
			log.Err(err).Msg("无法配置 WhatsApp 连接")
			m.recordConnectFailure(s, run, err, "wa-client-config-failed")
			return
		}
	}
	lid := device.GetLID().ToNonAD()
	run.ownLID.Store(&lid)
	bindingID, ok := inboxsession.BindingIDFromOwner(s.record.Owner)
	if !ok {
		log.Error().Str("owner", s.record.Owner).Msg("无法解析 Inbox binding_id，停止注册消息写入器")
		m.recordConnectFailure(s, run, errors.New("invalid inbox binding owner"), "wa-invalid-binding-owner")
		return
	}
	run.live = inbox.NewLiveEvents(run.ctx, s.record.ID, bindingID, log, client, m.sink, m.config.LiveEvents)
	run.media = inbox.NewMediaRetry(run.ctx, client, func(jid types.JID) bool {
		jid = jid.ToNonAD()
		return !jid.IsEmpty() && (jid == ownJID.ToNonAD() || jid == *run.ownLID.Load() || slices.Contains(s.metadata.PreviousOwnLIDs, jid))
	})
	// 每次连接只注册一个运行时事件处理器，配对 socket 不参与这里的消息消费。
	run.handlerID = client.AddEventHandlerWithSuccessStatus(func(raw any) bool {
		return s.handleEvent(m, log.WithContext(run.ctx), run, client, raw)
	})
	run.client.Store(client)
	if err = client.ConnectContext(run.ctx); err != nil && run.ctx.Err() == nil {
		log.Err(err).Msg("WhatsApp 连接失败")
		m.recordConnectFailure(s, run, err, "wa-connection-failed")
	}
}

// recordConnectFailure 统计连续连接失败，达到阈值后清理本地登录状态。
func (m *Manager) recordConnectFailure(s *session, run *connection, err error, code string) {
	count := int(s.connectFailures.Add(1))
	s.setState(StateUnknownError, code)
	maxFailures := m.config.MaxConnectFailures
	if maxFailures <= 0 {
		maxFailures = 3
	}
	m.log.Error().Str("login_id", s.record.ID).Str("connection_id", runID(run)).Int("failure_count", count).Err(err).Msg("WhatsApp 连接失败")
	if count > maxFailures && s.autoLogoutStarted.CompareAndSwap(false, true) {
		go m.autoLogoutAfterConnectFailures(s, run, count, err)
		return
	}
	// 退避时间沿用 WhatsMeow 的增长思路，避免断网时快速重试形成风暴。
	delay := time.Duration(count*2) * time.Second
	if delay > time.Minute {
		delay = time.Minute
	}
	m.scheduleReconnect(s, delay)
}

// autoLogoutAfterConnectFailures 删除失联账号的本地设备和登录记录，等待用户重新扫码。
func (m *Manager) autoLogoutAfterConnectFailures(s *session, run *connection, count int, cause error) {
	if run != nil {
		<-run.dialDone
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			m.log.Error().Interface("panic", recovered).Str("login_id", s.record.ID).Msg("自动注销 WhatsApp 账号时发生异常")
		}
	}()
	if current := m.get(s.record.ID); current != s {
		return
	}
	s.stop()
	s.setState(StateLoggedOut, "wa-auto-logout-after-connect-failures")
	ctx, cancel := context.WithTimeout(context.WithoutCancel(m.ctx), 30*time.Second)
	defer cancel()
	deviceJID := ""
	if s.metadata.WADeviceID != 0 {
		deviceJID = inboxsession.DeviceJID(s.record.ID, s.metadata.WADeviceID).String()
	}
	if err := m.deleteLocalAccount(ctx, s.record.Owner, s.record.ID, deviceJID); err != nil {
		m.log.Error().Err(err).Str("login_id", s.record.ID).Int("failure_count", count).Err(cause).Msg("自动注销 WhatsApp 账号失败")
		return
	}
	m.mu.Lock()
	delete(m.sessions, s.record.ID)
	m.mu.Unlock()
	m.log.Warn().Str("login_id", s.record.ID).Int("failure_count", count).Msg("WhatsApp 连接失败次数超限，已清理登录状态，等待重新扫码")
}

func (m *Manager) newClient(s *session, ctx context.Context, log zerolog.Logger, device *store.Device) *whatsmeow.Client {
	client := whatsmeow.NewClient(device, waLog.Zerolog(log))
	client.BackgroundEventCtx = log.WithContext(ctx)
	// 关闭 WhatsMeow 内部自动重连，所有重连统一交给 Manager 的全局队列。
	client.EnableAutoReconnect = false
	client.InitialAutoReconnect = false
	client.UseRetryMessageStore = m.config.UseRetryMessageStore
	client.SetForceActiveDeliveryReceipts(m.config.ForceActiveReceipts)
	client.SynchronousAck = true
	// 收件箱模式只做尽力投递，不在桥侧持久化临时解密事件。
	client.EnableDecryptedEventBuffer = false
	// 只接收实时消息，禁止 WhatsMeow 自动下载历史消息包。
	client.ManualHistorySyncDownload = true
	client.SendReportingTokens = true
	// 不向手机重新请求解密失败的消息，失败消息按尽力投递策略直接丢弃。
	client.AutomaticMessageRerequestFromPhone = false
	client.UnifiedSessionInterval = 24 * time.Hour
	return client
}

func (s *session) handleEvent(m *Manager, ctx context.Context, run *connection, client *whatsmeow.Client, raw any) bool {
	if ctx.Err() != nil {
		return false
	}
	switch evt := raw.(type) {
	case *events.Connected:
		lid := client.Store.GetLID().ToNonAD()
		run.ownLID.Store(&lid)
		s.connectFailures.Store(0)
		s.autoLogoutStarted.Store(false)
		s.setState(StateConnected, "")
		// 连接成功后把本机 PushName 写入登录资料，供 whoami 返回账号名称。
		if client.Store != nil {
			m.syncAccountPushName(s, client.Store.PushName)
		}
	case *events.PushNameSetting:
		if client.Store != nil {
			m.syncAccountPushName(s, client.Store.PushName)
		}
	case *events.AppStateSyncComplete:
		// 新设备首次同步 critical_block 时，昵称已写入 Store.PushName，但不会派发 PushNameSetting。
		// 只在这个集合完成后补写登录资料，避免 whoami 一直读不到 remote_profile.name。
		if evt.Name == appstate.WAPatchCriticalBlock && client != nil && client.Store != nil {
			m.syncAccountPushName(s, client.Store.PushName)
		}
	case *events.KeepAliveRestored, *events.OfflineSyncCompleted:
		if client.IsLoggedIn() {
			s.setState(StateConnected, "")
		}
	case *events.LoggedOut:
		// 401/LoggedOut 是认证失效的终态，不能按普通断线重新入队。
		if s.markLoggedOut() {
			run.cancel()
			go m.cleanupLoggedOut(s, run)
		}
	case *events.Disconnected:
		current := s.state.Load()
		if current.StateEvent == StateConnected || current.StateEvent == StateConnecting {
			s.state.CompareAndSwap(current, &Status{StateEvent: StateTransientDisconnect, Error: "wa-disconnected", Timestamp: time.Now().Unix()})
		}
		m.scheduleReconnect(s, 2*time.Second)
	case *events.KeepAliveTimeout:
		current := s.state.Load()
		if current.StateEvent == StateConnected || current.StateEvent == StateConnecting {
			s.state.CompareAndSwap(current, &Status{StateEvent: StateTransientDisconnect, Error: "wa-keepalive-timeout", Timestamp: time.Now().Unix()})
		}
		// 单次 ping 超时不代表连接已死，whatsmeow 本身允许短暂丢包后恢复；
		// 只有连续失败或超过强制重连阈值才断开，否则每次 20-30 秒的抖动都会引发全量重连风暴。
		if evt.ErrorCount >= 3 || time.Since(evt.LastSuccess) >= whatsmeow.KeepAliveMaxFailTime {
			m.scheduleReconnect(s, 2*time.Second)
		}
	case *events.StreamReplaced:
		s.setState(StateUnknownError, "wa-stream-replaced")
		m.scheduleReconnect(s, 2*time.Second)
	case *events.ClientOutdated:
		s.setState(StateUnknownError, "wa-client-outdated")
		m.scheduleReconnect(s, 2*time.Second)
	case *events.TemporaryBan:
		s.setState(StateBadCredentials, "wa-temporary-ban")
	case *events.ConnectFailure, *events.StreamError:
		s.setState(StateUnknownError, "wa-connection-failed")
		m.scheduleReconnect(s, 2*time.Second)
	case *events.MediaRetry:
		run.media.Handle(ctx, evt)
	default:
		if handled, success := run.live.Handle(ctx, raw); handled {
			return success
		}
	}
	return true
}

// markLoggedOut 标记认证失效，返回 false 表示已经启动过清理，避免重复处理。
func (s *session) markLoggedOut() bool {
	if !s.autoLogoutStarted.CompareAndSwap(false, true) {
		return false
	}
	s.setState(StateLoggedOut, "wa-logged-out")
	return true
}

// cleanupLoggedOut 在连接上下文取消后使用独立上下文清理失效账号。
// WhatsMeow 收到 401 后会先取消连接上下文，不能复用该上下文执行数据库删除。
func (m *Manager) cleanupLoggedOut(s *session, run *connection) {
	if run != nil {
		<-run.dialDone
	}
	if current := m.get(s.record.ID); current != s {
		return
	}
	s.stop()
	s.setState(StateLoggedOut, "wa-logged-out")

	ctx, cancel := context.WithTimeout(context.WithoutCancel(m.ctx), 30*time.Second)
	defer cancel()
	deviceJID := ""
	if s.metadata.WADeviceID != 0 {
		deviceJID = inboxsession.DeviceJID(s.record.ID, s.metadata.WADeviceID).String()
	}
	if err := m.deleteLocalAccount(ctx, s.record.Owner, s.record.ID, deviceJID); err != nil {
		m.log.Error().Err(err).Str("login_id", s.record.ID).Msg("WhatsApp 401 后清理本地登录状态失败")
		return
	}
	m.mu.Lock()
	delete(m.sessions, s.record.ID)
	m.mu.Unlock()
	m.log.Warn().Str("login_id", s.record.ID).Msg("WhatsApp 登录状态失效，已清理本地会话，等待重新扫码")
}

func (s *session) stop() {
	if run := s.run; run != nil {
		run.cancel()
		<-run.dialDone
		if client := run.client.Load(); client != nil {
			client.Disconnect()
			client.RemoveEventHandler(run.handlerID)
		}
		s.run = nil
	}
	s.setState(StateStopped, "")
}

// withClient 取得同一连接代的客户端。断开或重新配对时会取消当前请求。
func (m *Manager) withClient(ctx context.Context, owner, id string, fn func(context.Context, *whatsmeow.Client, *inbox.MediaRetry) error) error {
	var client *whatsmeow.Client
	var run *connection
	if err := m.withSession(owner, id, func(s *session) error {
		client = s.connectedClient()
		if client == nil {
			return ErrNotConnected
		}
		run = s.run
		return nil
	}); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(run.ctx, cancel)
	defer cancel()
	defer stop()
	if err := run.ctx.Err(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn(ctx, client, run.media)
}

// Send 通过所属绑定的连接发送 Inbox 消息。
func (m *Manager) Send(ctx context.Context, owner, id string, req inbox.SendRequest) (result *inbox.SendResponse, err error) {
	err = m.withClient(ctx, owner, id, func(ctx context.Context, client *whatsmeow.Client, _ *inbox.MediaRetry) error {
		result, err = inbox.Send(ctx, client, req)
		if err != nil {
			return err
		}
		if m.sink == nil {
			return errors.New("Inbox 写入器未配置，已发送消息无法确认入库")
		}
		bindingID, ok := inboxsession.BindingIDFromOwner(owner)
		if !ok {
			return errors.New("无法从 WhatsApp 所有者解析 Inbox binding_id")
		}
		evt := inbox.MessageEvent{
			BindingID:  bindingID,
			LoginID:    id,
			ChatID:     req.ChatID,
			ExternalID: result.MessageID,
			Direction:  "out",
			SenderID:   result.SenderID,
			MsgKind:    req.Type,
			Body:       req.Body,
			SentAt:     result.Timestamp,
		}
		if result.DirectPath != "" {
			evt.Media = &inbox.MessageMedia{
				MimeType: result.MimeType, Size: int64(result.FileLength),
				Width: req.Width, Height: req.Height, DurationMs: req.DurationMs,
				Filename: req.Filename, DirectPath: result.DirectPath,
				MediaKeyB64: result.MediaKey, FileSHA256B64: result.FileSHA256,
				FileEncSHA256B64: result.FileEncSHA256, MediaType: result.MediaType,
			}
		}
		stored, err := m.sink.InsertMessage(ctx, evt)
		if err != nil {
			return err
		}
		result.MsgID = stored.MessageID.String()
		if stored.MediaID != uuid.Nil {
			result.MediaURI = "inbox://whatsapp/" + stored.MediaID.String()
		}
		return nil
	})
	return
}

// Download 下载消息媒体，必要时由同一连接向手机申请新路径。
func (m *Manager) Download(ctx context.Context, owner, id string, req inbox.DownloadRequest) (data []byte, mime string, err error) {
	err = m.withClient(ctx, owner, id, func(ctx context.Context, client *whatsmeow.Client, retry *inbox.MediaRetry) error {
		data, mime, err = inbox.Download(ctx, client, req, retry.Wait)
		return err
	})
	return
}

// Contact 返回客户端可识别的联系人 ID 和用于展示的缓存资料。
type Contact struct {
	ID    string
	Phone string
	Info  types.ContactInfo
}

// Contacts 读取 WhatsMeow 联系人和 LID 映射。已有手机号和 LID 指向同一联系人时只返回一条。
func (m *Manager) Contacts(ctx context.Context, owner, id string) (contacts []Contact, err error) {
	err = m.withClient(ctx, owner, id, func(ctx context.Context, client *whatsmeow.Client, _ *inbox.MediaRetry) error {
		entries, err := client.Store.Contacts.GetAllContacts(ctx)
		if err != nil {
			return err
		}
		byID := make(map[string]Contact, len(entries))
		for jid, info := range entries {
			if info.FirstName == "" && info.FullName == "" {
				continue
			}
			jid = jid.ToNonAD()
			row := Contact{Info: info}
			switch jid.Server {
			case types.DefaultUserServer, types.HiddenUserServer:
				alt, err := client.Store.GetAltJID(ctx, jid)
				if err != nil {
					return err
				}
				row.ID = jid.User
				if jid.Server == types.HiddenUserServer {
					row.ID = "lid-" + jid.User
					if !alt.IsEmpty() {
						row.Phone = "+" + alt.User
					}
				} else {
					row.Phone = "+" + jid.User
					if !alt.IsEmpty() {
						row.ID = "lid-" + alt.User
					}
				}
				if info.PushName == "" {
					row.Info.PushName = entries[alt].PushName
				}
				if info.BusinessName == "" {
					row.Info.BusinessName = entries[alt].BusinessName
				}
			case types.BotServer:
				row.ID = "bot-" + jid.User
			default:
				continue
			}
			if _, exists := byID[row.ID]; !exists || jid.Server == types.DefaultUserServer {
				byID[row.ID] = row
			}
		}
		contacts = make([]Contact, 0, len(byID))
		for _, row := range byID {
			contacts = append(contacts, row)
		}
		return nil
	})
	return
}
