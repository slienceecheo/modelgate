CREATE TABLE config_version (
    version     INT          NOT NULL PRIMARY KEY,
    payload     CLOB         NOT NULL,
    description VARCHAR(255),
    created_by  VARCHAR(128),
    created_at  TIMESTAMP    NOT NULL
);
