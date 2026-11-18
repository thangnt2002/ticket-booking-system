-- W3C baggage header (e.g. userId) saved with the trace, restored by OutboxRelay.
IF COL_LENGTH('outbox_messages', 'trace_baggage') IS NULL
BEGIN
    ALTER TABLE outbox_messages ADD trace_baggage VARCHAR(500) NULL;
END;
