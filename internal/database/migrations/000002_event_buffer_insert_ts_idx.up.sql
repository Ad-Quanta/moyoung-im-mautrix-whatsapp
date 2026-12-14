-- 为按 insert_timestamp 清理解密事件缓冲表建立时间索引。
-- 迁移由应用事务执行，因此这里使用普通 CREATE INDEX，不能使用 CONCURRENTLY。
CREATE INDEX IF NOT EXISTS idx_evbuf_insert_ts
ON whatsmeow_event_buffer (insert_timestamp);
