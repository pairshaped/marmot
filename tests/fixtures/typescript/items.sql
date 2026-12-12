-- func: find_item
SELECT id, club_id, name, note, status, enabled, price, payload, opened_on, created_at
FROM items WHERE id = @id;

-- func: list_item_names
SELECT name FROM items WHERE club_id = @club_id ORDER BY name;

-- func: item_count
-- cardinality: one
SELECT count(*) FROM items;

-- func: create_item
INSERT INTO items (club_id, name, note, status, enabled, opened_on, created_at)
VALUES (@club_id, @name, @note, @status, @enabled, @opened_on, @created_at)
RETURNING id;

-- func: rename_item
UPDATE items SET name = @name WHERE id = @id;

-- func: items_with_status
SELECT id FROM items WHERE status = @status AND club_id = @club_id;

-- func: latest_name
-- cardinality: both
SELECT name FROM items ORDER BY id DESC LIMIT 1;
