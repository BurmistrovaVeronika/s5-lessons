CREATE SCHEMA IF NOT EXISTS dds;

CREATE TABLE IF NOT EXISTS dds.dm_users (
    id SERIAL PRIMARY KEY,
    user_id VARCHAR NOT NULL,
    user_name VARCHAR NOT NULL,
    user_login VARCHAR NOT NULL
);

TRUNCATE TABLE dds.dm_users;

INSERT INTO dds.dm_users (user_id, user_name, user_login) VALUES
('1', 'Arthur Dent', 'arthur'),
('2', 'Ford Prefect', 'ford'),
('3', 'Trillian', 'trillian'),
('4', 'Zaphod Beeblebrox', 'zaphod');