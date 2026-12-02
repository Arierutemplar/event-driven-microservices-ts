package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/export"
	"github.com/Arierutemplar/event-driven-microservices-ts/internal/repository"
)

// startExporter lanza el exportador a Parquet si hay S3_ENDPOINT y el repositorio es PostgreSQL.
// Devuelve un canal que se cierra cuando el worker termina, o nil si no se activó.
func startExporter(ctx context.Context, repo io.Closer) (<-chan struct{}, error) {
	endpoint := os.Getenv("S3_ENDPOINT")
	if endpoint == "" {
		slog.Info("S3_ENDPOINT no definido: exportación a Parquet desactivada")
		return nil, nil
	}
	pg, ok := repo.(*repository.PostgresRepository)
	if !ok {
		return nil, fmt.Errorf("exportación a Parquet requiere PostgreSQL")
	}
	useSSL, err := strconv.ParseBool(envString("S3_USE_SSL", "false"))
	if err != nil {
		return nil, fmt.Errorf("S3_USE_SSL inválido: %w", err)
	}
	bucket := envString("S3_BUCKET", "analytics-lake")
	store, err := export.NewS3Store(export.S3Config{
		Endpoint:    endpoint,
		AccessKey:   os.Getenv("S3_ACCESS_KEY"),
		SecretKey:   os.Getenv("S3_SECRET_KEY"),
		Bucket:      bucket,
		Region:      envString("S3_REGION", "us-east-1"),
		UseSSL:      useSSL,
		TLSCAFile:   os.Getenv("S3_TLS_CA_FILE"),
		TLSCertFile: os.Getenv("S3_TLS_CERT_FILE"),
		TLSKeyFile:  os.Getenv("S3_TLS_KEY_FILE"),
	})
	if err != nil {
		return nil, fmt.Errorf("inicializar exportación a Parquet: %w", err)
	}
	exp := export.New(pg.ExportSource(), store, export.Config{
		Interval:      envDuration("EXPORT_INTERVAL", 5*time.Minute),
		Poll:          envDuration("EXPORT_POLL", 15*time.Second),
		Lag:           envDuration("EXPORT_LAG", 30*time.Second),
		BatchSize:     envInt("EXPORT_BATCH_SIZE", 50000),
		Prefix:        os.Getenv("S3_PREFIX"),
		LifecycleDays: envInt("S3_LIFECYCLE_DAYS", 0),
		UploadTimeout: envDuration("EXPORT_UPLOAD_TIMEOUT", 30*time.Second),
		Retry: export.RetryPolicy{
			MaxAttempts: envInt("EXPORT_RETRY_ATTEMPTS", 5),
			BaseDelay:   envDuration("EXPORT_RETRY_BASE_DELAY", 500*time.Millisecond),
			MaxDelay:    envDuration("EXPORT_RETRY_MAX_DELAY", 10*time.Second),
		},
	})
	slog.Info("exportación a Parquet activada", "bucket", bucket, "endpoint", endpoint)

	done := make(chan struct{})
	go func() {
		defer close(done)
		exp.Run(ctx)
	}()
	return done, nil
}

// newLakeReader abre el data lake en S3/MinIO o, si no hay endpoint, en LAKE_DIR.
// nil sin error deja el endpoint en 503.
func newLakeReader() (*export.Lake, error) {
	prefix := os.Getenv("S3_PREFIX")
	if endpoint := os.Getenv("S3_ENDPOINT"); endpoint != "" {
		useSSL, err := strconv.ParseBool(envString("S3_USE_SSL", "false"))
		if err != nil {
			return nil, fmt.Errorf("S3_USE_SSL inválido: %w", err)
		}
		store, err := export.NewS3Store(export.S3Config{
			Endpoint:    endpoint,
			AccessKey:   os.Getenv("S3_ACCESS_KEY"),
			SecretKey:   os.Getenv("S3_SECRET_KEY"),
			Bucket:      envString("S3_BUCKET", "analytics-lake"),
			Region:      envString("S3_REGION", "us-east-1"),
			UseSSL:      useSSL,
			TLSCAFile:   os.Getenv("S3_TLS_CA_FILE"),
			TLSCertFile: os.Getenv("S3_TLS_CERT_FILE"),
			TLSKeyFile:  os.Getenv("S3_TLS_KEY_FILE"),
		})
		if err != nil {
			return nil, err
		}
		slog.Info("lectura del data lake en S3", "endpoint", endpoint, "prefix", prefix)
		return export.NewLake(store, prefix), nil
	}
	if dir := os.Getenv("LAKE_DIR"); dir != "" {
		store, err := export.NewDirStore(dir)
		if err != nil {
			return nil, err
		}
		slog.Info("lectura del data lake en disco", "dir", dir, "prefix", prefix)
		return export.NewLake(store, prefix), nil
	}
	slog.Info("S3_ENDPOINT y LAKE_DIR vacíos: GET /api/analytics/lake responde 503")
	return nil, nil
}
