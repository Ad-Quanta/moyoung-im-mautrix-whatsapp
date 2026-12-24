package inboxservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/inboxsession"
	"go.mau.fi/util/jsontime"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types/events"
)

// NewPairing 为 API 创建扫码或手机号配对，调用方负责取消未完成的配对。
func (m *Manager) NewPairing(phoneCode bool) (*inboxsession.Pairing, error) {
	m.life.RLock()
	defer m.life.RUnlock()
	if err := m.ready(); err != nil {
		return nil, err
	}
	pairing := inboxsession.NewPairing(phoneCode, m.log, m.devices.NewDevice, func(ctx context.Context, client *whatsmeow.Client) error {
		// 配对阶段也禁止下载历史消息包。
		client.ManualHistorySyncDownload = true
		if m.config.ConfigureClient != nil {
			return m.config.ConfigureClient(ctx, client, true)
		}
		return nil
	})
	pairing.SetConnectionSlot(func(ctx context.Context) error {
		select {
		case m.pairingGate <- struct{}{}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-m.ctx.Done():
			return m.ctx.Err()
		}
	}, func() { <-m.pairingGate })
	return pairing, nil
}

// CompletePairing 从已保存的设备创建运行会话，配对状态机已关闭原连接并移除事件处理器。
func (m *Manager) CompletePairing(ctx context.Context, owner string, pairing *inboxsession.Pairing, success *events.PairSuccess) (Snapshot, error) {
	owner, err := inboxsession.NormalizeBindingKey(owner)
	if err != nil {
		return Snapshot{}, err
	}
	if pairing == nil || success == nil || success.ID.Device == 0 || inboxsession.LoginID(success.ID) == "" {
		return Snapshot{}, errors.New("pairing result has no valid WhatsApp device")
	}
	if pairing.Client() == nil {
		return Snapshot{}, errors.New("pairing client is unavailable")
	}
	id := inboxsession.LoginID(success.ID)
	m.life.RLock()
	defer m.life.RUnlock()
	if err = m.ready(); err != nil {
		return Snapshot{}, err
	}
	defer m.byID.WithLock(id)()
	ctx, done := m.operationContext(ctx)
	defer done()
	previous, err := m.logins.GetByID(ctx, id)
	if err != nil {
		return Snapshot{}, err
	}
	device, err := m.devices.GetDevice(ctx, success.ID)
	if err != nil {
		return Snapshot{}, fmt.Errorf("verify paired device: %w", err)
	}
	if device == nil {
		return Snapshot{}, errors.New("paired device is missing from storage")
	}
	var oldDeviceJID string
	if previous != nil && previous.Owner != owner {
		oldMetadata := inboxsession.UserLoginMetadata{}
		if err = json.Unmarshal(previous.Metadata, &oldMetadata); err != nil {
			return Snapshot{}, fmt.Errorf("decode previous login metadata: %w", err)
		}
		if oldMetadata.WADeviceID != 0 {
			oldDeviceJID = inboxsession.DeviceJID(id, oldMetadata.WADeviceID).String()
		}
		if existing := m.get(id); existing != nil {
			existing.stop()
		}
		if err = m.deleteLocalAccount(ctx, previous.Owner, id, oldDeviceJID); err != nil {
			return Snapshot{}, fmt.Errorf("清理旧 WhatsApp 登录: %w", err)
		}
	}
	// 新设备从空资料开始，旧设备的资料和历史数据不继承。
	record, err := pairedRecord(owner, success, nil)
	if err != nil {
		return Snapshot{}, err
	}
	if err = m.logins.SavePaired(ctx, record); err != nil {
		return Snapshot{}, fmt.Errorf("save paired login: %w", err)
	}
	if existing := m.get(id); existing != nil {
		existing.stop()
	}
	// 配对状态机只负责完成认证，持久化后由独立会话运行时重新创建事件处理器。
	pairing.Cancel()
	s := newSession(record)
	m.mu.Lock()
	m.sessions[id] = s
	m.mu.Unlock()
	m.connect(s, false)
	if oldDeviceJID != "" {
		go m.logoutPreviousDevice(id, oldDeviceJID)
	}
	return s.snapshot(), nil
}

func (m *Manager) logoutPreviousDevice(loginID, deviceJID string) {
	ctx, cancel := context.WithTimeout(m.ctx, 60*time.Second)
	defer cancel()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		if current := m.get(loginID); current != nil {
			if client := current.connectedClient(); client != nil {
				if err := logoutWhatsAppDevice(ctx, client, deviceJID, false); err == nil {
					return
				} else {
					m.log.Warn().Err(err).Str("login_id", loginID).Str("device_jid", deviceJID).Msg("旧 WhatsApp 设备注销重试失败")
				}
			}
		}
		select {
		case <-ctx.Done():
			m.log.Warn().Str("login_id", loginID).Str("device_jid", deviceJID).Msg("旧 WhatsApp 设备注销重试超时")
			return
		case <-ticker.C:
		}
	}
}

func pairedRecord(owner string, success *events.PairSuccess, previous *inboxsession.LoginRecord) (*inboxsession.LoginRecord, error) {
	id := inboxsession.LoginID(success.ID)
	profile := map[string]json.RawMessage{}
	metadata := map[string]json.RawMessage{}
	if previous != nil {
		// 保留旧版本保存的未知字段和历史 LID，当前配对只更新设备号和配对时间。
		if len(previous.RemoteProfile) > 0 {
			if err := json.Unmarshal(previous.RemoteProfile, &profile); err != nil {
				return nil, fmt.Errorf("decode previous remote profile: %w", err)
			}
		}
		if err := json.Unmarshal(previous.Metadata, &metadata); err != nil {
			return nil, fmt.Errorf("decode previous metadata: %w", err)
		}
		if profile == nil {
			profile = map[string]json.RawMessage{}
		}
		if metadata == nil {
			metadata = map[string]json.RawMessage{}
		}
	}
	phone := "+" + id
	profile["phone"], _ = json.Marshal(phone)
	if success.BusinessName != "" {
		profile["name"], _ = json.Marshal(success.BusinessName)
	}
	metadata["wa_device_id"], _ = json.Marshal(success.ID.Device)
	metadata["logged_in_at"], _ = json.Marshal(jsontime.UnixNow())
	delete(metadata, "history_sync_portals_need_creating")
	profileJSON, err := json.Marshal(profile)
	if err != nil {
		return nil, err
	}
	metadataJSON, err := json.Marshal(metadata)
	if err != nil {
		return nil, err
	}
	return &inboxsession.LoginRecord{Owner: owner, ID: id, RemoteName: phone, RemoteProfile: profileJSON, Metadata: metadataJSON}, nil
}
