CREATE TABLE IF NOT EXISTS page_view_counts (
  page_url TEXT,
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  view_count BIGINT,
  PRIMARY KEY (page_url, window_start)
);

CREATE TABLE IF NOT EXISTS active_users (
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  active_user_count BIGINT,
  PRIMARY KEY (window_start)
);

CREATE TABLE IF NOT EXISTS user_sessions (
  user_id TEXT PRIMARY KEY,
  session_start TIMESTAMP,
  session_end TIMESTAMP,
  session_duration_seconds BIGINT
);