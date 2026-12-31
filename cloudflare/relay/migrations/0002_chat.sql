-- Per-article discussion with the LLM. A thread is keyed by `identifier`
-- alone, so the same article shown in two weeks shares one conversation;
-- `week` is kept so the local worker can locate the PDF / appraisal.
--
-- `status` tracks a user question until it is answered. Assistant rows (and
-- answered questions) are 'done'.
CREATE TABLE chat_messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    week TEXT NOT NULL,
    identifier TEXT NOT NULL,
    pmid TEXT NOT NULL DEFAULT '',
    doi TEXT NOT NULL DEFAULT '',
    journal TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    role TEXT NOT NULL CHECK (role IN ('user', 'assistant')),
    content TEXT NOT NULL,
    html TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL CHECK (
        status IN ('pending', 'processing', 'deferred', 'failed', 'done')
    ),
    note TEXT NOT NULL DEFAULT '',
    attempts INTEGER NOT NULL DEFAULT 0,
    retry_after INTEGER NOT NULL DEFAULT 0,
    reply_to INTEGER UNIQUE
);

CREATE INDEX chat_messages_thread_idx ON chat_messages (identifier, id);
-- The worker polls every few seconds; keep that query off a table scan.
CREATE INDEX chat_messages_status_idx ON chat_messages (status, retry_after);

CREATE TABLE chat_worker (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_seen TEXT NOT NULL
);
