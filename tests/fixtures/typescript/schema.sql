CREATE TABLE clubs (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL
) STRICT;
CREATE TABLE items (
    id INTEGER PRIMARY KEY,
    club_id INTEGER NOT NULL REFERENCES clubs (id),
    name TEXT NOT NULL,
    note TEXT,
    status TEXT NOT NULL,
    enabled INTEGER NOT NULL CONSTRAINT boolean CHECK (enabled IN (0, 1)),
    price REAL,
    payload BLOB,
    opened_on TEXT,
    created_at TEXT NOT NULL
) STRICT;
