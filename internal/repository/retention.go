package repository

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
)

// PurgeExported deletes at most limit rows older than age and at or below the committed watermark.
func (r *PostgresRepository) PurgeExported(ctx context.Context, age time.Duration, limit int) (int64, error) {
	if age < time.Second || limit < 1 || limit > 5000 {
		return 0, fmt.Errorf("retención: duración o tamaño de lote inválido")
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("retención: iniciar transacción: %w", err)
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := tx.Rollback(c); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			slog.Error("retención: rollback fallido", "error", err)
		}
	}()
	var lastID int64
	if err := tx.QueryRow(ctx, `SELECT last_id FROM export_state WHERE name=$1 FOR SHARE`, exportStateName).Scan(&lastID); err != nil {
		return 0, fmt.Errorf("retención: leer watermark: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		WITH candidates AS (
			SELECT id FROM events
			WHERE id <= $1 AND ingested_at < now() - ($2 * interval '1 second')
			ORDER BY ingested_at, id
			LIMIT $3 FOR UPDATE SKIP LOCKED
		)
		DELETE FROM events e USING candidates c WHERE e.id = c.id`,
		lastID, age.Seconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("retención: borrar lote: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("retención: confirmar lote: %w", err)
	}
	return tag.RowsAffected(), nil
}
