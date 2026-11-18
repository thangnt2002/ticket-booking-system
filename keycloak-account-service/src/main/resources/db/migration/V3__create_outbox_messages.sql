-- Transactional outbox (com.booking.common.outbox.OutboxMessage), relayed to Kafka by OutboxRelay.
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'outbox_messages')
BEGIN
CREATE TABLE outbox_messages (
                       id UNIQUEIDENTIFIER NOT NULL,
                       aggregate_id UNIQUEIDENTIFIER NOT NULL,
                       event_type VARCHAR(100) NOT NULL,
                       topic VARCHAR(200) NOT NULL,
                       message_key VARCHAR(100) NOT NULL,
                       payload NVARCHAR(MAX) NOT NULL,
                       status VARCHAR(20) NOT NULL,
                       retry_count INT NOT NULL DEFAULT 0,
                       last_error VARCHAR(1000),
                       created_at DATETIMEOFFSET(6) NOT NULL,
                       published_at DATETIMEOFFSET(6),
                       next_attempt_at DATETIMEOFFSET(6),
                       trace_parent VARCHAR(100),
                       CONSTRAINT pk_outbox_messages PRIMARY KEY (id),
                       CONSTRAINT ck_outbox_messages_status CHECK (status IN ('PENDING', 'SENT', 'FAILED'))
);
END;

IF NOT EXISTS (SELECT * FROM sys.indexes WHERE name = 'ix_outbox_status_created' AND object_id = OBJECT_ID('outbox_messages'))
BEGIN
    CREATE NONCLUSTERED INDEX ix_outbox_status_created
        ON outbox_messages(status, created_at);
END;
