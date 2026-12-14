USE github_data;

DROP TRIGGER IF EXISTS trg_before_insert_github_users;
DROP TRIGGER IF EXISTS trg_after_insert_github_users;
DROP TRIGGER IF EXISTS trg_before_update_github_users;
DROP TRIGGER IF EXISTS trg_after_update_github_users;
DROP TRIGGER IF EXISTS trg_before_delete_github_users;
DROP TRIGGER IF EXISTS trg_after_delete_github_users;

DROP TABLE IF EXISTS log_github_users;
DROP TABLE IF EXISTS log_github_users_after;

-- ============================================================
-- 1. Bảng change_log: mọi thay đổi của mọi bảng, thứ tự toàn cục theo seq
-- ============================================================
CREATE TABLE IF NOT EXISTS change_log (
    seq         BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,  -- thứ tự + watermark cho producer
    table_name  VARCHAR(64)       NOT NULL,                  -- bảng nguồn
    op          ENUM('I','U','D') NOT NULL,                  -- INSERT / UPDATE / DELETE
    row_id      BIGINT            NOT NULL,                  -- khóa của dòng bị đổi (không FK)
    before_data JSON              NULL,                      -- OLD, NULL khi I
    after_data  JSON              NULL,                      -- NEW, NULL khi D
    changed_at  TIMESTAMP(6)      NOT NULL DEFAULT CURRENT_TIMESTAMP(6),  -- UTC, chỉ để đọc, không để sắp thứ tự
    INDEX idx_change_log_row (table_name, row_id)
);

-- 2. Trigger AFTER (không dùng BEFORE: upsert chạy BEFORE INSERT cho mọi dòng,
--    kể cả dòng trùng khóa, nên sinh INSERT giả)
DROP TRIGGER IF EXISTS trg_github_users_ai;
DROP TRIGGER IF EXISTS trg_github_users_au;
DROP TRIGGER IF EXISTS trg_github_users_ad;

DELIMITER //

-- INSERT: chỉ có NEW
CREATE TRIGGER trg_github_users_ai
AFTER INSERT ON github_users
FOR EACH ROW
BEGIN
    INSERT INTO change_log (table_name, op, row_id, before_data, after_data)
    VALUES ('github_users', 'I', NEW.id,
            NULL,
            JSON_OBJECT('id', NEW.id, 'login', NEW.login, 'gravatar_id', NEW.gravatar_id,
                        'avatar_url', NEW.avatar_url, 'api_url', NEW.api_url,
                        'html_url', NEW.html_url, 'user_type', NEW.user_type,
                        'site_admin', NEW.site_admin));
END //

-- UPDATE: có cả OLD và NEW; chỉ ghi khi ít nhất 1 cột thật sự đổi.
-- Dùng <=> vì NOT (NULL = 'a') là NULL (IF coi là sai, bỏ sót thay đổi),
-- còn NOT (NULL <=> 'a') là 1.
CREATE TRIGGER trg_github_users_au
AFTER UPDATE ON github_users
FOR EACH ROW
BEGIN
    IF NOT (OLD.id          <=> NEW.id
        AND OLD.login       <=> NEW.login
        AND OLD.gravatar_id <=> NEW.gravatar_id
        AND OLD.avatar_url  <=> NEW.avatar_url
        AND OLD.api_url     <=> NEW.api_url
        AND OLD.html_url    <=> NEW.html_url
        AND OLD.user_type   <=> NEW.user_type
        AND OLD.site_admin  <=> NEW.site_admin) THEN
        INSERT INTO change_log (table_name, op, row_id, before_data, after_data)
        VALUES ('github_users', 'U', NEW.id,
                JSON_OBJECT('id', OLD.id, 'login', OLD.login, 'gravatar_id', OLD.gravatar_id,
                            'avatar_url', OLD.avatar_url, 'api_url', OLD.api_url,
                            'html_url', OLD.html_url, 'user_type', OLD.user_type,
                            'site_admin', OLD.site_admin),
                JSON_OBJECT('id', NEW.id, 'login', NEW.login, 'gravatar_id', NEW.gravatar_id,
                            'avatar_url', NEW.avatar_url, 'api_url', NEW.api_url,
                            'html_url', NEW.html_url, 'user_type', NEW.user_type,
                            'site_admin', NEW.site_admin));
    END IF;
END //

-- DELETE: chỉ có OLD
CREATE TRIGGER trg_github_users_ad
AFTER DELETE ON github_users
FOR EACH ROW
BEGIN
    INSERT INTO change_log (table_name, op, row_id, before_data, after_data)
    VALUES ('github_users', 'D', OLD.id,
            JSON_OBJECT('id', OLD.id, 'login', OLD.login, 'gravatar_id', OLD.gravatar_id,
                        'avatar_url', OLD.avatar_url, 'api_url', OLD.api_url,
                        'html_url', OLD.html_url, 'user_type', OLD.user_type,
                        'site_admin', OLD.site_admin),
            NULL);
END //

DELIMITER ;

SHOW TRIGGERS LIKE 'github_users';   -- kỳ vọng: 3 dòng (ai, au, ad)
