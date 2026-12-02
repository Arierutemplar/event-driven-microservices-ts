package repository

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
	"github.com/jackc/pgx/v5"
)

// ExportTenant reads a single PostgreSQL snapshot in ID order.
func (r *PostgresRepository) ExportTenant(ctx context.Context, tenant string, emit func(domain.ExportRecord) error) error {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return fmt.Errorf("exportación de tenant: iniciar: %w", err)
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := tx.Rollback(c); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			slog.Error("exportación de tenant: rollback fallido", "error", err)
		}
	}()
	rows, err := tx.Query(ctx, `SELECT id, event_id, tenant_id, event_type, user_id,
		COALESCE(payload::text, ''), COALESCE(msg_id, ''), created_at
		FROM events WHERE tenant_id=$1 ORDER BY id`, tenant)
	if err != nil {
		return fmt.Errorf("exportación de tenant: consultar: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var record domain.ExportRecord
		if err := rows.Scan(&record.ID, &record.EventID, &record.TenantID, &record.EventType,
			&record.UserID, &record.Payload, &record.MsgID, &record.CreatedAt); err != nil {
			return fmt.Errorf("exportación de tenant: leer: %w", err)
		}
		if err := emit(record); err != nil {
			return fmt.Errorf("exportación de tenant: transmitir: %w", err)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("exportación de tenant: consultar: %w", err)
	}
	rows.Close()
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("exportación de tenant: confirmar snapshot: %w", err)
	}
	return nil
}
