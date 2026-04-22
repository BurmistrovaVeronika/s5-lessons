CREATE TABLE IF NOT EXISTS dm_users (
    id SERIAL PRIMARY KEY,
    user_id VARCHAR NOT NULL,
    user_name VARCHAR NOT NULL,
    user_login VARCHAR NOT NULL
);