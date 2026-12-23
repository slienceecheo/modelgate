CREATE TABLE api_key (
    id       BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
    key_hash VARCHAR(128) NOT NULL UNIQUE,
    name     VARCHAR(128) NOT NULL,
    enabled  BOOLEAN      NOT NULL
);
