package export

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
)

// ObjectReader lee objetos Parquet ya escritos por el exportador.
type ObjectReader interface {
	ListKeys(ctx context.Context, prefix string) ([]string, error)
	Get(ctx context.Context, key string) ([]byte, error)
}

// Lake lee el data lake frío filtrando por tenant, rango y tipo.
type Lake struct {
	store  ObjectReader
	prefix string
}

func NewLake(store ObjectReader, prefix string) *Lake {
	return &Lake{store: store, prefix: strings.Trim(prefix, "/")}
}

// Read devuelve filas de Parquet del tenant, de la más reciente a la más antigua.
func (l *Lake) Read(ctx context.Context, f domain.LakeFilter) ([]domain.LakeEvent, error) {
	f, err := domain.NormalizeLake(f)
	if err != nil {
		return nil, err
	}
	var matched []domain.LakeEvent
	for _, prefix := range dayPrefixes(l.prefix, f.TenantID, f.From, f.To) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		keys, err := l.store.ListKeys(ctx, prefix)
		if err != nil {
			return nil, err
		}
		for _, key := range keys {
			if !strings.HasSuffix(key, ".parquet") {
				continue
			}
			data, err := l.store.Get(ctx, key)
			if err != nil {
				return nil, fmt.Errorf("export: leer %s: %w", key, err)
			}
			rows, err := Decode(data)
			if err != nil {
				return nil, fmt.Errorf("export: decodificar %s: %w", key, err)
			}
			for _, row := range rows {
				if row.TenantID != f.TenantID {
					continue
				}
				ts := row.CreatedAt.UTC()
				if ts.Before(f.From) || !ts.Before(f.To) {
					continue
				}
				if f.EventType != "" && row.EventType != f.EventType {
					continue
				}
				matched = append(matched, domain.LakeEvent{
					EventID: row.EventID, TenantID: row.TenantID, EventType: row.EventType,
					UserID: row.UserID, Payload: row.Payload, Timestamp: ts,
				})
			}
		}
	}
	sort.Slice(matched, func(i, j int) bool {
		if !matched[i].Timestamp.Equal(matched[j].Timestamp) {
			return matched[i].Timestamp.After(matched[j].Timestamp)
		}
		return matched[i].EventID < matched[j].EventID
	})
	if len(matched) > f.Limit {
		matched = matched[:f.Limit]
	}
	return matched, nil
}

// dayPrefixes enumera las particiones Hive del rango [from, to) para un tenant.
func dayPrefixes(prefix, tenant string, from, to time.Time) []string {
	start := time.Date(from.UTC().Year(), from.UTC().Month(), from.UTC().Day(), 0, 0, 0, 0, time.UTC)
	last := to.UTC().Add(-time.Nanosecond)
	end := time.Date(last.Year(), last.Month(), last.Day(), 0, 0, 0, 0, time.UTC)
	var out []string
	for d := start; !d.After(end); d = d.AddDate(0, 0, 1) {
		dir := fmt.Sprintf("year=%04d/month=%02d/day=%02d/tenant=%s/", d.Year(), int(d.Month()), d.Day(), sanitizeTenant(tenant))
		if prefix != "" {
			dir = prefix + "/" + dir
		}
		out = append(out, dir)
	}
	return out
}

// Decode lee un archivo Parquet producido por Encode. No usa CGO.
func Decode(data []byte) ([]domain.ExportRecord, error) {
	reader := parquet.NewGenericReader[Row](bytes.NewReader(data))
	defer func() { _ = reader.Close() }()

	var rows []Row
	buf := make([]Row, 128)
	for {
		n, err := reader.Read(buf)
		rows = append(rows, buf[:n]...)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	out := make([]domain.ExportRecord, len(rows))
	for i, row := range rows {
		out[i] = domain.ExportRecord{
			ID: row.ID, EventID: row.EventID, TenantID: row.TenantID, EventType: row.EventType,
			UserID: row.UserID, Payload: row.Payload, MsgID: row.MsgID, CreatedAt: row.CreatedAt.UTC(),
		}
	}
	return out, nil
}
