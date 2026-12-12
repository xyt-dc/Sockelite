-- ============================================================
--  个人信息收集表 —— PostgreSQL 建表脚本
--  用法（项目根目录）：
--    su postgres -c "psql -c \"CREATE ROLE app LOGIN PASSWORD 'change_me';\""
--    su postgres -c "psql -c \"CREATE DATABASE socketlite OWNER app;\""
--    PGPASSWORD=change_me psql -h 127.0.0.1 -U app -d socketlite -f web/schema.sql
-- ============================================================

CREATE TABLE IF NOT EXISTS person (
    id          bigserial      PRIMARY KEY,
    name        text           NOT NULL CHECK (length(name) BETWEEN 1 AND 64),
    class_name  text           NOT NULL CHECK (length(class_name) BETWEEN 1 AND 64),
    gender      text           NOT NULL CHECK (gender IN ('male','female','other')),
    age         int            NOT NULL CHECK (age BETWEEN 1 AND 150),
    -- 服务端写的创建时间，永远由 DB 生成，不让客户端传（防止伪造/时钟不一致）
    created_at  timestamptz    NOT NULL DEFAULT now()
);

-- 列表页按 id 倒序取最新，建索引避免全表扫
CREATE INDEX IF NOT EXISTS person_created_idx ON person (created_at DESC, id DESC);

-- 验证：插入一条再读回来
-- INSERT INTO person(name, class_name, gender, age)
--   VALUES ('张三', '计科 2301', 'male', 20) RETURNING *;
-- SELECT id, name, class_name, gender, age, created_at FROM person ORDER BY id DESC LIMIT 20;