package inboxservice

import (
	"testing"

	"github.com/Ad-Quanta/moyoung-im-mautrix-whatsapp/internal/inboxsession"
)

func TestMarkLoggedOutIsTerminalAndIdempotent(t *testing.T) {
	s := newSession(&inboxsession.LoginRecord{ID: "15550001", Metadata: []byte(`{"wa_device_id":1}`)})
	if !s.markLoggedOut() {
		t.Fatal("首次 LoggedOut 事件应启动清理")
	}
	status := s.state.Load()
	if status.StateEvent != StateLoggedOut || status.Error != "wa-logged-out" {
		t.Fatalf("状态=%+v", status)
	}
	if s.markLoggedOut() {
		t.Fatal("重复 LoggedOut 事件不应重复启动清理")
	}
}
