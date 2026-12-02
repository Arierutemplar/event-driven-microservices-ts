package usecase

import (
	"context"
	"errors"

	"github.com/Arierutemplar/event-driven-microservices-ts/internal/domain"
)

// ErrLakeUnavailable indica que no hay S3 ni un directorio local configurado.
var ErrLakeUnavailable = errors.New("analytics: data lake no configurado")

// LakeReader lee eventos fríos ya exportados.
type LakeReader interface {
	Read(ctx context.Context, f domain.LakeFilter) ([]domain.LakeEvent, error)
}

// LakeService aísla la consulta histórica del transporte HTTP.
type LakeService struct {
	reader LakeReader
}

func NewLakeService(reader LakeReader) *LakeService {
	return &LakeService{reader: reader}
}

func (s *LakeService) Read(ctx context.Context, f domain.LakeFilter) ([]domain.LakeEvent, error) {
	if s == nil || s.reader == nil {
		return nil, ErrLakeUnavailable
	}
	return s.reader.Read(ctx, f)
}
