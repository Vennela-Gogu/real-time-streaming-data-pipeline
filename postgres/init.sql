CREATE TABLE page_view_counts (
  page_url TEXT,
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  view_count BIGINT,
  PRIMARY KEY (page_url, window_start)
);

CREATE TABLE active_users (
  window_start TIMESTAMP PRIMARY KEY,
  active_users BIGINT
);

CREATE TABLE user_sessions (
  user_id TEXT PRIMARY KEY,
  session_start TIMESTAMP,
  session_end TIMESTAMP,
  duration_seconds BIGINT
);