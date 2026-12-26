-- Keep the original Start key independent of the request and its receipt.
-- Older files have no such witness. Preserve their keys on upgrade, including
-- inconsistent ones, so unrelated runs remain available for inspection.
CREATE TABLE engine_start_request_links (
    system_id TEXT PRIMARY KEY NOT NULL REFERENCES engine_start030_requests(system_id),
    request_id TEXT UNIQUE NOT NULL,
    delivery_id TEXT
) WITHOUT ROWID;
INSERT INTO engine_start_request_links(system_id,request_id,delivery_id)
    SELECT system_id,request_id,json_extract(request_json,'$.entry.deliveryId')
    FROM engine_start030_requests;
CREATE TRIGGER engine_start_request_link_insert AFTER INSERT ON engine_start030_requests
BEGIN
    INSERT INTO engine_start_request_links(system_id,request_id,delivery_id)
        VALUES(NEW.system_id,NEW.request_id,json_extract(NEW.request_json,'$.entry.deliveryId'));
END;
CREATE TRIGGER engine_start_request_link_immutable BEFORE UPDATE ON engine_start_request_links
BEGIN SELECT RAISE(ABORT, 'immutable Start key'); END;
CREATE TRIGGER engine_start_request_link_retained BEFORE DELETE ON engine_start_request_links
BEGIN SELECT RAISE(ABORT, 'retained Start key'); END;

-- A displaced request must not appear absent, even on the first opening of
-- a damaged older file. Healthy Starts put no entries in this index.
CREATE INDEX engine_start_displaced_keys ON engine_start030_requests(
    json_extract(request_json,'$.requestId')
) WHERE json_extract(request_json,'$.requestId') IS NOT request_id;

-- A delivery mentioned by any retained Start stays reserved even if an old
-- registry was damaged. Non-unique indexes keep such files diagnosable.
CREATE INDEX engine_start_original_delivery ON engine_start_request_links(delivery_id)
    WHERE delivery_id IS NOT NULL;
CREATE INDEX engine_start_claimed_delivery ON engine_start030_requests(
    json_extract(request_json,'$.entry.deliveryId')
) WHERE json_extract(request_json,'$.entry.deliveryId') IS NOT NULL;
