package inbox

import (
	"context"
	"database/sql"
	"encoding/base64"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/util/dbutil"
)

const PlatformWhatsApp = "whatsapp"

var inboxSchemaPattern = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// DatabaseSink 直接把 WhatsApp 事件写入 Router 使用的 Inbox schema。
type DatabaseSink struct {
	db     *dbutil.Database
	schema string
}

// NewDatabaseSink 使用桥已打开的 PostgreSQL 连接池，按独立 schema 写入 Inbox。
func NewDatabaseSink(db *dbutil.Database, schema string) (*DatabaseSink, error) {
	schema = strings.TrimSpace(strings.ToLower(schema))
	if !inboxSchemaPattern.MatchString(schema) || strings.HasPrefix(schema, "pg_") || schema == "public" || schema == "information_schema" {
		return nil, fmt.Errorf("无效的 Inbox schema: %q", schema)
	}
	return &DatabaseSink{db: db, schema: schema}, nil
}

// InsertMessage 将消息和媒体元数据在同一个事务中写入 Inbox，重复消息由唯一键忽略。
func (s *DatabaseSink) InsertMessage(ctx context.Context, evt MessageEvent) (InsertMessageResult, error) {
	if s == nil || s.db == nil {
		return InsertMessageResult{}, fmt.Errorf("Inbox 数据库写入器未配置")
	}
	sentAt, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(evt.SentAt))
	if err != nil {
		return InsertMessageResult{}, fmt.Errorf("解析消息时间失败: %w", err)
	}
	mediaID := uuid.Nil
	messageID := uuid.New()
	hasMedia := evt.Media != nil
	err = s.db.DoTxn(ctx, nil, func(tx context.Context) error {
		if hasMedia {
			mediaID = uuid.New()
			media := evt.Media
			mediaKey, err := decodeMediaField(media.MediaKeyB64)
			if err != nil {
				return fmt.Errorf("解析媒体密钥失败: %w", err)
			}
			fileSHA, err := decodeMediaField(media.FileSHA256B64)
			if err != nil {
				return fmt.Errorf("解析媒体 SHA256 失败: %w", err)
			}
			fileEncSHA, err := decodeMediaField(media.FileEncSHA256B64)
			if err != nil {
				return fmt.Errorf("解析媒体加密 SHA256 失败: %w", err)
			}
			if _, err = s.db.Exec(tx, fmt.Sprintf(`
				INSERT INTO %s.inbox_media (
					id, binding_id, platform, mime_type, size, width, height, duration_ms, filename,
					direct_path, media_key, file_sha256, file_enc_sha256, media_type
				) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`, s.schema),
				mediaID, evt.BindingID, PlatformWhatsApp, media.MimeType, media.Size, media.Width, media.Height,
				media.DurationMs, media.Filename, media.DirectPath, mediaKey, fileSHA, fileEncSHA, media.MediaType,
			); err != nil {
				return fmt.Errorf("写入 Inbox 媒体失败: %w", err)
			}
		}
		var args []any
		if hasMedia {
			args = []any{messageID, evt.BindingID, PlatformWhatsApp, evt.ChatID, evt.ExternalID, evt.Direction, evt.SenderID, evt.MsgKind, evt.Body, sentAt.UTC(), mediaID}
		} else {
			args = []any{messageID, evt.BindingID, PlatformWhatsApp, evt.ChatID, evt.ExternalID, evt.Direction, evt.SenderID, evt.MsgKind, evt.Body, sentAt.UTC(), nil}
		}
		result, err := s.db.Exec(tx, fmt.Sprintf(`
			INSERT INTO %s.inbox_messages (
				id, binding_id, platform, chat_id, external_id, direction, sender_id, msg_kind, body, sent_at, media_id
			) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
			ON CONFLICT (binding_id, platform, external_id) DO NOTHING`, s.schema), args...)
		if err != nil {
			return fmt.Errorf("写入 Inbox 消息失败: %w", err)
		}
		if hasMedia {
			if affected, _ := result.RowsAffected(); affected == 0 {
				if _, err = s.db.Exec(tx, fmt.Sprintf(`DELETE FROM %s.inbox_media WHERE id=$1`, s.schema), mediaID); err != nil {
					return fmt.Errorf("清理重复消息媒体失败: %w", err)
				}
			}
		}
		if strings.TrimSpace(evt.GroupName) != "" {
			if _, err = s.db.Exec(tx, fmt.Sprintf(`
				INSERT INTO %s.inbox_chats (binding_id, platform, chat_id, group_name, updated_at)
				VALUES ($1,$2,$3,$4,NOW())
				ON CONFLICT (binding_id, platform, chat_id)
				DO UPDATE SET group_name=EXCLUDED.group_name, updated_at=NOW()`, s.schema), evt.BindingID, PlatformWhatsApp, evt.ChatID, evt.GroupName); err != nil {
				return fmt.Errorf("更新 Inbox 群名失败: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return InsertMessageResult{}, err
	}
	// INSERT ... ON CONFLICT 不返回已有主键，因此统一查询最终行，确保发送响应和事件回显使用同一 Inbox ID。
	var storedMediaID *uuid.UUID
	if err = s.db.QueryRow(ctx, fmt.Sprintf(`SELECT id, media_id FROM %s.inbox_messages WHERE binding_id=$1 AND platform=$2 AND external_id=$3`, s.schema), evt.BindingID, PlatformWhatsApp, evt.ExternalID).Scan(&messageID, &storedMediaID); err != nil {
		return InsertMessageResult{}, fmt.Errorf("查询已写入 Inbox 消息失败: %w", err)
	}
	if storedMediaID != nil {
		mediaID = *storedMediaID
	}
	return InsertMessageResult{MessageID: messageID, MediaID: mediaID}, nil
}

// UpdateChatName 更新 Inbox 中的群名缓存，不经过 im-router HTTP 接口。
func (s *DatabaseSink) UpdateChatName(ctx context.Context, evt ChatNameEvent) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("Inbox 数据库写入器未配置")
	}
	_, err := s.db.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s.inbox_chats (binding_id, platform, chat_id, group_name, updated_at)
		VALUES ($1,$2,$3,$4,NOW())
		ON CONFLICT (binding_id, platform, chat_id)
		DO UPDATE SET group_name=EXCLUDED.group_name, updated_at=NOW()`, s.schema), evt.BindingID, PlatformWhatsApp, evt.ChatID, evt.GroupName)
	return err
}

// LookupChatName 查询 Inbox 中已保存的群名，空名同样表示已确认终态。
func (s *DatabaseSink) LookupChatName(ctx context.Context, loginID, chatID string) (ChatNameLookup, error) {
	if s == nil || s.db == nil {
		return ChatNameLookup{}, fmt.Errorf("Inbox 数据库写入器未配置")
	}
	var groupName string
	err := s.db.QueryRow(ctx, fmt.Sprintf(`SELECT group_name FROM %s.inbox_chats WHERE binding_id=$1 AND platform=$2 AND chat_id=$3`, s.schema), loginID, PlatformWhatsApp, chatID).Scan(&groupName)
	if err != nil {
		if err == sql.ErrNoRows {
			return ChatNameLookup{}, nil
		}
		return ChatNameLookup{}, err
	}
	return ChatNameLookup{Found: true, GroupName: groupName}, nil
}

func decodeMediaField(value string) ([]byte, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, nil
	}
	return base64.StdEncoding.DecodeString(value)
}
