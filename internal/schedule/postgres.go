package schedule

import (
	"context"
	"database/sql"
	_ "embed"
)

//go:embed schema.sql
var schema string

// Migrate создаёт таблицу расписания, если её ещё нет.
func Migrate(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, schema)
	return err
}

// PGStorage хранит расписание в PostgreSQL.
type PGStorage struct {
	DB *sql.DB
}

// List возвращает все слоты в порядке возрастания времени.
func (p PGStorage) List(ctx context.Context) ([]Slot, error) {
	rows, err := p.DB.QueryContext(ctx,
		`SELECT to_char(at, 'HH24:MI'), COALESCE(client, '') FROM slots ORDER BY at`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var slots []Slot
	for rows.Next() {
		var sl Slot
		if err := rows.Scan(&sl.Time, &sl.Client); err != nil {
			return nil, err
		}
		slots = append(slots, sl)
	}
	return slots, rows.Err()
}

// Add добавляет слот или возвращает ErrExists.
func (p PGStorage) Add(ctx context.Context, t string) error {
	return addSlot(ctx, p, t)
}

// Fill вставляет весь пакет одним запросом, сохраняя существующие записи.
func (p PGStorage) Fill(ctx context.Context, times []string) (int, error) {
	if err := checkTimes(times); err != nil {
		return 0, err
	}
	res, err := p.DB.ExecContext(ctx, `
		INSERT INTO slots (at)
		SELECT t::time FROM unnest($1::text[]) AS t
		ORDER BY 1
		ON CONFLICT (at) DO NOTHING`, times)
	if err != nil {
		return 0, err
	}
	n, err := res.RowsAffected()
	return int(n), err
}

// Book записывает клиента, только если слот свободен.
func (p PGStorage) Book(ctx context.Context, t, client string) error {
	if err := checkClient(client); err != nil {
		return err
	}
	// UPDATE и проверка существования видят один и тот же снимок таблицы.
	var booked, exists bool
	err := p.DB.QueryRowContext(ctx, `
		WITH booked AS (
			UPDATE slots SET client = $2
			WHERE at = $1 AND (client IS NULL OR client = '')
			RETURNING 1
		)
		SELECT EXISTS (SELECT 1 FROM booked),
		       EXISTS (SELECT 1 FROM slots WHERE at = $1)`, t, client).Scan(&booked, &exists)
	if err != nil {
		return err
	}
	if !exists {
		return &TimeError{Time: t, Err: ErrNotFound}
	}
	if !booked {
		return &TimeError{Time: t, Err: ErrTaken}
	}
	return nil
}

// Cancel освобождает слот и возвращает имя клиента.
func (p PGStorage) Cancel(ctx context.Context, t string) (string, error) {
	return p.changeBooking(ctx, t, nil)
}

// Move переносит запись между слотами в одной транзакции.
func (p PGStorage) Move(ctx context.Context, from, to string) (string, error) {
	return p.changeBooking(ctx, from, &to)
}

// lockBookings читает и блокирует слоты в одном порядке для встречных переносов.
func lockBookings(ctx context.Context, tx *sql.Tx, from string, to *string) (bookings, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT to_char(at, 'HH24:MI'), COALESCE(client, '')
		FROM slots WHERE at IN ($1, $2)
		ORDER BY at FOR UPDATE`, from, to)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	locked := make(bookings)
	for rows.Next() {
		var t, client string
		if err := rows.Scan(&t, &client); err != nil {
			return nil, err
		}
		locked[t] = client
	}
	return locked, rows.Err()
}

// При отмене to равен nil, поэтому запросы затрагивают только исходный слот.
func (p PGStorage) changeBooking(ctx context.Context, from string, to *string) (string, error) {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()

	locked, err := lockBookings(ctx, tx, from, to)
	if err != nil {
		return "", err
	}
	client, err := locked.bookedClient(from)
	if err != nil {
		return "", err
	}
	if to != nil {
		if err := locked.requireFree(*to); err != nil {
			return "", err
		}
	}

	_, err = tx.ExecContext(ctx, `
		UPDATE slots SET client = CASE WHEN at = $2 THEN $3 ELSE NULL END
		WHERE at IN ($1, $2)`, from, to, client)
	if err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return client, nil
}
