-- Inbox for com.booking.common.idempotency.IdempotencyGuard: one row per Kafka message already handled.
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'processed_messages')
BEGIN
CREATE TABLE processed_messages (
                       message_id UNIQUEIDENTIFIER NOT NULL,
                       consumer VARCHAR(100) NOT NULL,
                       processed_at DATETIMEOFFSET(6) NOT NULL,
                       CONSTRAINT pk_processed_messages PRIMARY KEY (message_id)
);
END;
