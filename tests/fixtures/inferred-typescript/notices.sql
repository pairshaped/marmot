-- func: find_previous
-- cardinality: inferred
SELECT previous FROM notices WHERE id = @id;

-- func: find_notice
-- cardinality: inferred
SELECT id, status FROM notices WHERE id = @id;

-- func: first_notice
-- cardinality: inferred
SELECT id, status FROM notices ORDER BY id LIMIT 1;

-- func: list_notices
SELECT id, status FROM notices ORDER BY id;
