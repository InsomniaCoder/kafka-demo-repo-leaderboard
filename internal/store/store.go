package store

import (
	"database/sql"

	_ "github.com/mattn/go-sqlite3"
)

type DB struct {
	sql *sql.DB
}

func Open(dsn string) (*DB, error) {
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, err
	}
	s := &DB{sql: db}
	if err := s.migrate(); err != nil {
		return nil, err
	}
	return s, nil
}

func (d *DB) Close() error {
	return d.sql.Close()
}

func (d *DB) migrate() error {
	_, err := d.sql.Exec(`
		CREATE TABLE IF NOT EXISTS events (
			id          INTEGER PRIMARY KEY AUTOINCREMENT,
			repo        TEXT NOT NULL,
			group_name  TEXT NOT NULL,
			event_type  TEXT NOT NULL,
			actor       TEXT,
			payload     TEXT,
			created_at  DATETIME NOT NULL,
			ingested_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);
		CREATE TABLE IF NOT EXISTS producer_state (
			repo          TEXT PRIMARY KEY,
			last_event_id TEXT NOT NULL,
			updated_at    DATETIME DEFAULT CURRENT_TIMESTAMP
		);
	`)
	return err
}
