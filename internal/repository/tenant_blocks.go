package repository

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
)

const tenantLockSeed = 727274003

// AcquireTenantIngest holds a shared lock until the request has finished publishing.
func (r *PostgresRepository) AcquireTenantIngest(ctx context.Context, tenant string) (func(), bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("bloqueo de tenant: iniciar: %w", err)
	}
	release := func() { rollbackTenantTx(tx) }
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock_shared(hashtextextended($1, $2))`, tenant, tenantLockSeed); err != nil {
		release()
		return nil, false, fmt.Errorf("bloqueo de tenant: obtener permiso: %w", err)
	}
	var blocked bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM tenant_blocks WHERE tenant_id=$1)`, tenant).Scan(&blocked); err != nil {
		release()
		return nil, false, fmt.Errorf("bloqueo de tenant: consultar: %w", err)
	}
	if blocked {
		release()
		return nil, false, nil
	}
	return release, true, nil
}

func rollbackTenantTx(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		slog.Error("bloqueo de tenant: rollback fallido", "error", err)
	}
}

// SetTenantBlocked serializes changes with in-flight ingest requests across replicas.
func (r *PostgresRepository) SetTenantBlocked(ctx context.Context, tenant string, blocked bool) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("bloqueo de tenant: iniciar: %w", err)
	}
	defer rollbackTenantTx(tx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, $2))`, tenant, tenantLockSeed); err != nil {
		return fmt.Errorf("bloqueo de tenant: obtener lock: %w", err)
	}
	if blocked {
		_, err = tx.Exec(ctx, `INSERT INTO tenant_blocks (tenant_id) VALUES ($1) ON CONFLICT (tenant_id) DO NOTHING`, tenant)
	} else {
		_, err = tx.Exec(ctx, `DELETE FROM tenant_blocks WHERE tenant_id=$1`, tenant)
	}
	if err != nil {
		return fmt.Errorf("bloqueo de tenant: actualizar: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("bloqueo de tenant: confirmar: %w", err)
	}
	return nil
}
