CREATE TABLE IF NOT EXISTS slots (
    at     TIME PRIMARY KEY,
    client TEXT CHECK (client <> '')
);
