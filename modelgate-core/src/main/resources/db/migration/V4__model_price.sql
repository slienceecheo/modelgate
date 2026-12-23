CREATE TABLE model_price (
    model            VARCHAR(128) PRIMARY KEY,
    input_per_mtok   DECIMAL(18, 6) NOT NULL,
    output_per_mtok  DECIMAL(18, 6) NOT NULL,
    currency         VARCHAR(8)     NOT NULL
);
