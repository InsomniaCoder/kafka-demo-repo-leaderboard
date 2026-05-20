package store

import "database/sql"

func (d *DB) GetLastEventID(repo string) (string, error) {
	var id string
	err := d.sql.QueryRow(
		`SELECT last_event_id FROM producer_state WHERE repo = ?`, repo,
	).Scan(&id)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return id, err
}

func (d *DB) SetLastEventID(repo, eventID string) error {
	_, err := d.sql.Exec(
		`INSERT INTO producer_state (repo, last_event_id, updated_at)
		 VALUES (?, ?, CURRENT_TIMESTAMP)
		 ON CONFLICT(repo) DO UPDATE SET last_event_id = excluded.last_event_id,
		                                 updated_at = CURRENT_TIMESTAMP`,
		repo, eventID,
	)
	return err
}
