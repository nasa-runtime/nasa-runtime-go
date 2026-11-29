-- 业务作用：为同一 Saga 步骤的正向执行、取消和接续提供共用的持久串行化点。
CREATE TABLE IF NOT EXISTS saga_participant_step (
    saga_id VARCHAR(256) NOT NULL,
    step_name VARCHAR(128) NOT NULL,
    tenant_id VARCHAR(256) NOT NULL,
    workflow_name VARCHAR(128) NOT NULL,
    definition_version INT UNSIGNED NOT NULL,
    definition_digest CHAR(64) NOT NULL,
    forward_status VARCHAR(32) NOT NULL,
    cancel_status VARCHAR(32) NOT NULL,
    compensation_status VARCHAR(32) NOT NULL,
    resolution_status VARCHAR(32) NOT NULL,
    execute_effect_id CHAR(36) NOT NULL,
    cancel_effect_id CHAR(36) NULL,
    compensate_effect_id CHAR(36) NULL,
    resolve_effect_id CHAR(36) NULL,
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT chk_saga_participant_definition_digest CHECK (
        CHAR_LENGTH(definition_digest) = 64
        AND BINARY definition_digest = BINARY LOWER(definition_digest)
        AND definition_digest NOT REGEXP '[^0-9a-f]'
    ),
    PRIMARY KEY (saga_id, step_name),
    UNIQUE KEY uk_execute_effect (execute_effect_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
