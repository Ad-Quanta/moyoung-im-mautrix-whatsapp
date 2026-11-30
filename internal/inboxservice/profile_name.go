package inboxservice

import (
	"encoding/json"
	"strings"

	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/inboxsession"
)

// syncAccountPushName 保存当前 WhatsApp 账号的 PushName。
// 空值和电话号码不会写入，避免 Router 把号码当成展示名。
func (m *Manager) syncAccountPushName(s *session, rawName string) {
	name := strings.TrimSpace(rawName)
	if s == nil || s.record == nil || name == "" || phoneLike(name) {
		return
	}
	m.mu.Lock()
	updated, changed, err := profileWithName(s.record.RemoteProfile, name)
	record := inboxsession.LoginRecord{}
	if err == nil && changed {
		record = *s.record
		record.RemoteProfile = append(json.RawMessage(nil), updated...)
	}
	m.mu.Unlock()
	if err != nil {
		m.log.Err(err).Str("login_id", s.record.ID).Msg("WhatsApp 账号名称资料无法解析")
		return
	}
	if !changed {
		return
	}
	if err = m.logins.SavePaired(m.ctx, &record); err != nil {
		m.log.Err(err).Str("login_id", s.record.ID).Msg("WhatsApp 账号名称保存失败")
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if current := m.sessions[s.record.ID]; current == s {
		s.record.RemoteProfile = record.RemoteProfile
	}
}

// profileWithName 只更新 profile.name，并保留电话等已有字段。
func profileWithName(raw json.RawMessage, name string) (json.RawMessage, bool, error) {
	profile := map[string]json.RawMessage{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &profile); err != nil {
			return nil, false, err
		}
	}
	if profile == nil {
		profile = map[string]json.RawMessage{}
	}
	var current string
	if existing, ok := profile["name"]; ok {
		if err := json.Unmarshal(existing, &current); err != nil {
			return nil, false, err
		}
	}
	if strings.TrimSpace(current) == name {
		return raw, false, nil
	}
	encoded, err := json.Marshal(name)
	if err != nil {
		return nil, false, err
	}
	profile["name"] = encoded
	updated, err := json.Marshal(profile)
	if err != nil {
		return nil, false, err
	}
	return updated, true, nil
}

// phoneLike 判断值是否只由电话号码字符组成。
func phoneLike(value string) bool {
	digits := 0
	for _, r := range strings.TrimSpace(value) {
		switch {
		case r >= '0' && r <= '9':
			digits++
		case r == '+', r == '-', r == ' ', r == '(', r == ')':
		default:
			return false
		}
	}
	return digits >= 8
}
