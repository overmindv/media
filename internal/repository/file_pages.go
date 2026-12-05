package repository

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/overmindv/media/internal/apperror"
	"github.com/overmindv/media/internal/domain"
)

// ListFilesPage возвращает до limit+1 строк для определения продолжения.
func (r *Postgres) ListFilesPage(ctx context.Context, ownerID, status string, limit int, after *domain.FilePosition) ([]domain.File, error) {
	if limit < 1 || limit > domain.MaxFilePageSize {
		return nil, errors.New("invalid file page limit")
	}

	return r.readFileList(ctx, fileCursorStatement(ownerID, status, limit, after))
}

func fileListCondition(ownerID, status string) pg.BoolExpression {
	// Владелец фиксирован WHERE: tombstone проверяется один раз, а не для каждой строки.
	condition := pg.AND(files.OwnerUserID.EQ(uuidParam(ownerID)), files.DeletedAt.IS_NULL(), pg.NOT(erasedOwner(uuidParam(ownerID))))
	if status != "" {
		condition = condition.AND(files.Status.EQ(pg.Text(status)))
	}

	return condition
}

func fileListStatement(condition pg.BoolExpression, limit int) pg.SelectStatement {
	return selectFile().WHERE(condition).ORDER_BY(files.CreatedAt.DESC(), files.ID.DESC()).
		FETCH_FIRST(pg.Int(int64(limit))).ROWS_ONLY()
}

func fileCursorStatement(ownerID, status string, limit int, after *domain.FilePosition) pg.SelectStatement {
	condition := fileListCondition(ownerID, status)
	if after != nil {
		condition = condition.AND(pg.ROW(files.CreatedAt, files.ID).
			LT(pg.ROW(pg.TimestampzT(after.CreatedAt), uuidParam(after.ID))))
	}

	return fileListStatement(condition, limit+1)
}

func (r *Postgres) readFileList(ctx context.Context, statement pg.SelectStatement) ([]domain.File, error) {
	if r.requireDeletionSync {
		if err := r.deletionBarrier(); err != nil {
			return nil, apperror.New(apperror.InternalError, "privacy state unavailable", http.StatusServiceUnavailable)
		}
	}
	rows, err := query(ctx, r.pool, statement)
	if err != nil {
		return nil, fmt.Errorf("получить список файлов: %w", err)
	}
	defer rows.Close()
	items := make([]domain.File, 0)
	for rows.Next() {
		file, scanErr := scanFile(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("прочитать файл списка: %w", scanErr)
		}
		items = append(items, file)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("обойти список файлов: %w", err)
	}

	return items, nil
}
