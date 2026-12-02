package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/repository"
)

func startRetention(ctx context.Context, repo io.Closer) (<-chan struct{}, error) {
	raw := os.Getenv("EVENT_RETENTION")
	if raw == "" {
		return nil, nil
	}
	age, err := time.ParseDuration(raw)
	if err != nil || age < time.Second {
		return nil, fmt.Errorf("EVENT_RETENTION debe ser una duración de al menos 1s")
	}
	interval := time.Hour
	if raw = os.Getenv("EVENT_RETENTION_INTERVAL"); raw != "" {
		interval, err = time.ParseDuration(raw)
		if err != nil || interval < time.Second {
			return nil, fmt.Errorf("EVENT_RETENTION_INTERVAL debe ser una duración de al menos 1s")
		}
	}
	batch := 500
	if raw = os.Getenv("EVENT_RETENTION_BATCH_SIZE"); raw != "" {
		batch, err = strconv.Atoi(raw)
		if err != nil || batch < 1 || batch > 5000 {
			return nil, fmt.Errorf("EVENT_RETENTION_BATCH_SIZE debe estar entre 1 y 5000")
		}
	}
	pg, ok := repo.(*repository.PostgresRepository)
	if !ok {
		return nil, fmt.Errorf("EVENT_RETENTION requiere PostgreSQL")
	}
	if os.Getenv("S3_ENDPOINT") == "" {
		slog.Warn("retención activa sin exportador: el watermark no avanzará automáticamente")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				c, cancel := context.WithTimeout(ctx, 30*time.Second)
				deleted, err := pg.PurgeExported(c, age, batch)
				cancel()
				if err != nil {
					if ctx.Err() == nil {
						slog.Error("retención: purga fallida", "error", err)
					}
				} else if deleted > 0 {
					slog.Info("retención: lote purgado", "eventos", deleted)
				}
			}
		}
	}()
	return done, nil
}
