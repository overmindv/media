package service

import (
	"context"
	"fmt"
	"net/http"

	"github.com/google/uuid"
	"github.com/overmindv/media/internal/apperror"
	"github.com/overmindv/media/internal/domain"
)

// ListFilesPage возвращает файлы владельца после полной позиции последней строки.
func (s *Service) ListFilesPage(ctx context.Context, actor domain.Actor, status string, limit int, cursor string) (domain.FilePage, error) {
	if err := validateFileList(actor, status); err != nil {
		return domain.FilePage{}, err
	}
	owner, err := uuid.Parse(actor.UserID)
	if err != nil {
		return domain.FilePage{}, apperror.New(apperror.PermissionDenied, "требуется авторизация", http.StatusForbidden)
	}
	if limit < 1 || limit > domain.MaxFilePageSize {
		return domain.FilePage{}, apperror.New(apperror.ValidationError, "invalid file page limit", http.StatusBadRequest)
	}
	scope := fileCursorScope(owner.String(), status)
	after, err := decodeFileCursor(cursor, scope)
	if err != nil {
		return domain.FilePage{}, apperror.New(apperror.ValidationError, "invalid file cursor", http.StatusBadRequest)
	}
	items, err := s.repository.ListFilesPage(ctx, owner.String(), status, limit, after)
	if err != nil {
		return domain.FilePage{}, fmt.Errorf("получить страницу файлов: %w", err)
	}
	page := domain.FilePage{
		Items: items,
		Limit: limit,
	}
	if page.Items == nil {
		page.Items = []domain.File{}
	}
	if len(items) > limit {
		page.Items = items[:limit]
		last := page.Items[limit-1]
		page.NextCursor, err = encodeFileCursor(domain.FilePosition{
			ID:        last.ID,
			CreatedAt: last.CreatedAt,
		}, scope)
		if err != nil {
			return domain.FilePage{}, fmt.Errorf("создать cursor страницы файлов: %w", err)
		}
	}

	return page, nil
}

func validateFileList(actor domain.Actor, status string) error {
	if actor.UserID == "" {
		return apperror.New(apperror.PermissionDenied, "требуется авторизация", http.StatusForbidden)
	}
	switch domain.Status(status) {
	case "", domain.StatusPendingUpload, domain.StatusQuarantined, domain.StatusProcessing, domain.StatusReady, domain.StatusRejected, domain.StatusDeleted:
		return nil
	default:
		return apperror.New(apperror.ValidationError, "неизвестный статус файла", http.StatusBadRequest)
	}
}
