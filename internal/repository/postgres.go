package repository

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/media/internal/apperror"
	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/media/internal/repair"
)

type Postgres struct {
	pool                *pgxpool.Pool
	allowUnscannedLocal bool
	requireDeletionSync bool
	deletionSynced      atomic.Int64
}

// New создаёт PostgreSQL repository Media.
func New(pool *pgxpool.Pool, allowUnscannedLocal bool) *Postgres {
	return &Postgres{pool: pool, allowUnscannedLocal: allowUnscannedLocal}
}

func NewWithDeletionSync(pool *pgxpool.Pool, allowUnscannedLocal bool) *Postgres {
	r := New(pool, allowUnscannedLocal)
	r.requireDeletionSync = true

	return r
}

func (r *Postgres) DeletionReady(ctx context.Context) error {
	if err := r.deletionBarrier(); err != nil {
		return err
	}

	return freshDeletionLedger(ctx, r.pool, time.Now().UTC())
}

func (r *Postgres) InvalidateDeletionSync() { r.deletionSynced.Store(0) }

func (r *Postgres) deletionBarrier() error {
	stamp := r.deletionSynced.Load()
	when := time.Unix(0, stamp)
	now := time.Now()
	if stamp == 0 || when.Before(now.Add(-time.Minute)) || when.After(now.Add(time.Minute)) {
		return repair.ErrUnsafe
	}

	return nil
}

// Ping проверяет соединение с PostgreSQL.
func (r *Postgres) Ping(ctx context.Context) error {
	if err := r.pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping PostgreSQL: %w", err)
	}

	return nil
}

func (r *Postgres) ActiveSize(ctx context.Context, ownerUserID string) (int64, error) {
	var size int64
	stmt := pg.SELECT(pg.COALESCE(scalar(pg.SELECT(quotas.UsedBytes).FROM(quotas).
		WHERE(quotas.OwnerUserID.EQ(uuidParam(ownerUserID)))), pg.Int64(0)))
	if err := queryRow(ctx, r.pool, stmt).Scan(&size); err != nil {
		return 0, fmt.Errorf("получить active media size: %w", err)
	}

	return size, nil
}

// CreateUpload атомарно сохраняет файл и upload-сессию.
func (r *Postgres) CreateUpload(ctx context.Context, file domain.File, session domain.UploadSession, quota domain.UploadQuota) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("начать транзакцию upload: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if r.requireDeletionSync {
		if syncErr := r.deletionBarrier(); syncErr != nil {
			return apperror.New(apperror.InternalError, "privacy state unavailable", http.StatusServiceUnavailable)
		}
	}
	if guardErr := guardLiveOwner(ctx, tx, file.OwnerUserID); guardErr != nil {
		if errors.Is(guardErr, ErrScanCancelled) {
			return apperror.New(apperror.PermissionDenied, "owner unavailable", http.StatusForbidden)
		}

		return guardErr
	}
	if expireErr := expireUploadIntents(ctx, tx, file.OwnerUserID); expireErr != nil {
		return expireErr
	}
	initQuota := quotas.INSERT(quotas.OwnerUserID).VALUES(file.OwnerUserID).ON_CONFLICT().DO_NOTHING()
	if _, initErr := exec(ctx, tx, initQuota); initErr != nil {
		return initErr
	}
	var used int64
	var multipart int
	lockQuota := pg.SELECT(quotas.UsedBytes, quotas.MultipartSessions).FROM(quotas).
		WHERE(quotas.OwnerUserID.EQ(uuidParam(file.OwnerUserID))).FOR(pg.UPDATE())
	if lockErr := queryRow(ctx, tx, lockQuota).Scan(&used, &multipart); lockErr != nil {
		return lockErr
	}
	var denied error
	if file.SizeBytes > quota.MaxBytes-used {
		denied = apperror.New(apperror.FileTooLarge, "превышена квота хранилища пользователя", http.StatusRequestEntityTooLarge)
	} else if session.Mode == domain.UploadModeMultipart && multipart >= quota.MaxMultipartSessions {
		denied = apperror.New(apperror.UploadLimitReached, "слишком много активных multipart-загрузок", http.StatusTooManyRequests)
	}
	if denied != nil {
		// Keep the expired reservations released even when this request cannot fit.
		if commitErr := tx.Commit(ctx); commitErr != nil {
			return commitErr
		}

		return denied
	}
	insertFile := files.INSERT(files.ID, files.OwnerUserID, files.Purpose, files.Visibility, files.OriginalName,
		files.DeclaredContentType, files.SizeBytes, files.ChecksumSha256, files.Status,
		files.CreatedAt, files.UpdatedAt, files.UploadExpiresAt, files.UploadMultipart).
		VALUES(file.ID, file.OwnerUserID, file.Purpose, file.Visibility, file.OriginalName,
			file.DeclaredContentType, file.SizeBytes, file.ChecksumSHA256, file.Status,
			file.CreatedAt, file.UpdatedAt, session.ExpiresAt, session.Mode == domain.UploadModeMultipart)
	if _, err = exec(ctx, tx, insertFile); err != nil {
		return fmt.Errorf("вставить файл: %w", err)
	}
	insertSession := sessions.INSERT(sessions.FileID, sessions.Mode, sessions.Bucket, sessions.ObjectKey,
		sessions.MultipartID, sessions.ExpectedSize, sessions.ChecksumSha256, sessions.ContentType,
		sessions.ExpiresAt, sessions.PartSize).
		VALUES(session.FileID, session.Mode, session.Bucket, session.ObjectKey, session.MultipartID,
			session.ExpectedSize, session.Checksum, session.ContentType, session.ExpiresAt, session.PartSize)
	_, err = exec(ctx, tx, insertSession)
	if err != nil {
		return fmt.Errorf("вставить upload-сессию: %w", err)
	}
	if commitErr := tx.Commit(ctx); commitErr != nil {
		return fmt.Errorf("зафиксировать upload-транзакцию: %w", commitErr)
	}

	return nil
}

func expireUploadIntents(ctx context.Context, tx pgx.Tx, ownerID string) error {
	expiredID := pg.StringColumn("id")
	expired := pg.CTE("expired", expiredID).AS(pg.SELECT(files.ID).FROM(files).
		WHERE(pg.AND(files.OwnerUserID.EQ(uuidParam(ownerID)), files.Status.EQ(filePending),
			files.DeletedAt.IS_NULL(), files.UploadExpiresAt.LT_EQ(statementTime))).
		ORDER_BY(files.UploadExpiresAt.ASC(), files.ID.ASC()).LIMIT(100).FOR(pg.UPDATE().SKIP_LOCKED()))
	code := pg.Text(apperror.UploadExpired)
	releasedID := pg.StringColumn("id")
	released := pg.CTE("released", releasedID).AS(files.UPDATE(files.Status, files.FailureCode, files.UpdatedAt).
		SET(fileRejected, code, pg.NOW()).FROM(expired).WHERE(files.ID.EQ(expiredID)).
		RETURNING(files.ID))
	stmt := pg.WITH(expired, released)(rejectedEvent(released, releasedID, code))
	_, err := exec(ctx, tx, firstCTEMaterialized{stmt})

	return err
}

func lockQuotaBatch(ctx context.Context, tx pgx.Tx, fileIDs []string) error {
	owners := pg.SELECT(files.OwnerUserID).FROM(files).WHERE(files.ID.EQ(pg.ANY(uuidArray(fileIDs))))
	stmt := pg.SELECT(quotas.OwnerUserID).FROM(quotas).WHERE(quotas.OwnerUserID.IN(owners)).
		ORDER_BY(quotas.OwnerUserID.ASC()).FOR(pg.UPDATE())
	rows, err := query(ctx, tx, stmt)
	if err != nil {
		return err
	}
	_, err = pgx.CollectRows(rows, pgx.RowTo[string])

	return err
}

func (r *Postgres) SetMultipartID(ctx context.Context, fileID, uploadID string) error {
	activeID := pg.StringColumn("id")
	active := pg.CTE("active", activeID).AS(pg.SELECT(files.ID).FROM(files).
		WHERE(pg.AND(files.ID.EQ(uuidParam(fileID)), files.Status.EQ(filePending),
			files.DeletedAt.IS_NULL(), files.UploadExpiresAt.GT(statementTime))).FOR(pg.UPDATE()))
	stmt := pg.WITH(active)(sessions.UPDATE(sessions.MultipartID).SET(pg.Text(uploadID)).FROM(active).
		WHERE(pg.AND(sessions.FileID.EQ(activeID), sessions.Mode.EQ(pg.Text(string(domain.UploadModeMultipart))),
			sessions.MultipartID.EQ(pg.Text("")))))
	tag, err := exec(ctx, r.pool, stmt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return apperror.New(apperror.UploadExpired, "upload-сессия больше не активна", http.StatusGone)
	}

	return nil
}

func (r *Postgres) FailUploadIntent(ctx context.Context, fileID string) error {
	stmt := files.UPDATE(files.Status, files.FailureCode, files.UpdatedAt).
		SET(fileRejected, pg.Text(apperror.ProcessingFailed), pg.NOW()).
		WHERE(pg.AND(files.ID.EQ(uuidParam(fileID)), files.Status.EQ(filePending), files.DeletedAt.IS_NULL()))
	_, err := exec(ctx, r.pool, stmt)

	return err
}

// GetFile возвращает активный или soft-deleted файл по UUID.
func (r *Postgres) GetFile(ctx context.Context, id string) (domain.File, error) {
	if r.requireDeletionSync {
		if err := r.deletionBarrier(); err != nil {
			return domain.File{}, apperror.New(apperror.InternalError, "privacy state unavailable", http.StatusServiceUnavailable)
		}
	}
	stmt := selectFile().WHERE(files.ID.EQ(uuidParam(id)).AND(pg.NOT(erasedOwner(files.OwnerUserID))))
	file, err := scanFile(queryRow(ctx, r.pool, stmt))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.File{}, apperror.New(apperror.FileNotFound, "файл не найден", http.StatusNotFound)
	}
	if err != nil {
		return domain.File{}, fmt.Errorf("получить файл: %w", err)
	}

	return file, nil
}

// GetUploadSession возвращает upload-сессию файла.
func (r *Postgres) GetUploadSession(ctx context.Context, fileID string) (domain.UploadSession, error) {
	stmt := selectUploadSession().FROM(sessions).WHERE(sessions.FileID.EQ(uuidParam(fileID)))
	session, err := scanUploadSession(queryRow(ctx, r.pool, stmt))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.UploadSession{}, apperror.New(apperror.FileNotFound, "upload-сессия не найдена", http.StatusNotFound)
	}
	if err != nil {
		return domain.UploadSession{}, fmt.Errorf("получить upload-сессию: %w", err)
	}

	return session, nil
}

func scanUploadSession(row scanner) (domain.UploadSession, error) {
	var session domain.UploadSession
	err := row.Scan(
		&session.FileID, &session.Mode, &session.Bucket, &session.ObjectKey,
		&session.MultipartID, &session.ExpectedSize, &session.Checksum,
		&session.ContentType, &session.ExpiresAt, &session.CompletedAt, &session.PartSize,
	)

	return session, err
}

// GetObjectKey возвращает физический ключ готового blob.
func (r *Postgres) GetObjectKey(ctx context.Context, fileID, variant string) (string, error) {
	var key string
	source := files.INNER_JOIN(blobs, blobs.ID.EQ(files.BlobID))
	eligible := pg.AND(files.ID.EQ(uuidParam(fileID)), files.Status.EQ(fileReady), pg.NOT(erasedOwner(files.OwnerUserID)),
		blobs.DeletedAt.IS_NULL(), blobs.ScanStatus.EQ(cleanScan), blobs.ScanVerified.OR(pg.Bool(r.allowUnscannedLocal)))
	stmt := pg.SELECT(blobs.ObjectKey).FROM(source).WHERE(eligible)
	if variant != "" && variant != "original" {
		stmt = pg.SELECT(variants.ObjectKey).FROM(source.INNER_JOIN(variants,
			variants.BlobID.EQ(blobs.ID).AND(variants.Name.EQ(pg.Text(variant))))).WHERE(eligible)
	}
	err := queryRow(ctx, r.pool, stmt).Scan(&key)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", apperror.New(apperror.FileNotReady, "файл ещё не готов", http.StatusConflict)
	}
	if err != nil {
		return "", fmt.Errorf("получить object key: %w", err)
	}

	return key, nil
}

// CompleteUpload locks the file until the bounded storage check and the state transition finish.
func (r *Postgres) CompleteUpload(ctx context.Context, fileID string, verify func(context.Context, domain.UploadSession) (string, error)) (domain.File, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return domain.File{}, fmt.Errorf("начать complete upload: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var owner string
	if readErr := queryRow(ctx, tx, pg.SELECT(files.OwnerUserID).FROM(files).WHERE(files.ID.EQ(uuidParam(fileID)))).Scan(&owner); readErr != nil {
		return domain.File{}, readErr
	}
	if guardErr := guardLiveOwner(ctx, tx, owner); guardErr != nil {
		return domain.File{}, guardErr
	}
	lock := selectFile().WHERE(files.ID.EQ(uuidParam(fileID))).FOR(pg.UPDATE())
	file, err := scanFile(queryRow(ctx, tx, lock))
	if err != nil {
		return domain.File{}, fmt.Errorf("lock complete upload: %w", err)
	}
	if file.FailureCode == apperror.UploadExpired {
		return domain.File{}, apperror.New(apperror.UploadExpired, "upload-сессия истекла", http.StatusGone)
	}
	if file.Status != domain.StatusPendingUpload {
		return file, nil
	}
	active := selectUploadSession().FROM(sessions).
		WHERE(sessions.FileID.EQ(uuidParam(fileID)).AND(sessions.ExpiresAt.GT(statementTime)))
	session, err := scanUploadSession(queryRow(ctx, tx, active))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.File{}, apperror.New(apperror.UploadExpired, "upload-сессия истекла", http.StatusGone)
	}
	if err != nil {
		return domain.File{}, err
	}
	detectedType, err := verify(ctx, session)
	if err != nil {
		return domain.File{}, err
	}
	updateFile := files.UPDATE(files.Status, files.DetectedContentType, files.SizeBytes, files.ChecksumSha256, files.UpdatedAt).
		SET(fileQuarantined, pg.Text(detectedType), pg.Int64(session.ExpectedSize), pg.Text(session.Checksum), pg.NOW()).
		WHERE(files.ID.EQ(uuidParam(fileID))).RETURNING(files.UpdatedAt)
	if err = queryRow(ctx, tx, updateFile).Scan(&file.UpdatedAt); err != nil {
		return domain.File{}, fmt.Errorf("обновить статус файла: %w", err)
	}
	complete := sessions.UPDATE(sessions.CompletedAt).SET(pg.NOW()).WHERE(sessions.FileID.EQ(uuidParam(fileID)))
	if _, err := exec(ctx, tx, complete); err != nil {
		return domain.File{}, fmt.Errorf("завершить upload-сессию: %w", err)
	}
	scan := jobs.INSERT(jobs.ID, jobs.FileID, jobs.Kind).VALUES(uuid.NewString(), fileID, scanJob)
	if _, err := exec(ctx, tx, scan); err != nil {
		return domain.File{}, fmt.Errorf("создать media job: %w", err)
	}
	if _, err := exec(ctx, tx, fileEvent(fileID, "file.uploaded", fileIDPayload(fileID))); err != nil {
		return domain.File{}, fmt.Errorf("создать outbox event: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.File{}, fmt.Errorf("зафиксировать complete upload: %w", err)
	}
	file.Status, file.DetectedContentType = domain.StatusQuarantined, detectedType
	file.SizeBytes, file.ChecksumSHA256 = session.ExpectedSize, session.Checksum

	return file, nil
}

// ListFiles возвращает страницу файлов владельца.
func (r *Postgres) ListFiles(ctx context.Context, ownerID, status string, limit, offset int) (domain.FileList, error) {
	if r.requireDeletionSync {
		if err := r.deletionBarrier(); err != nil {
			return domain.FileList{}, apperror.New(apperror.InternalError, "privacy state unavailable", http.StatusServiceUnavailable)
		}
	}
	stmt := selectFile().WHERE(pg.AND(files.OwnerUserID.EQ(uuidParam(ownerID)), files.DeletedAt.IS_NULL(),
		pg.NOT(erasedOwner(files.OwnerUserID)),
		pg.OR(pg.Text(status).EQ(pg.Text("")), files.Status.EQ(pg.Text(status))))).
		ORDER_BY(files.CreatedAt.DESC()).OFFSET(int64(offset)).FETCH_FIRST(pg.Int(int64(limit))).ROWS_ONLY()
	rows, err := query(ctx, r.pool, stmt)
	if err != nil {
		return domain.FileList{}, fmt.Errorf("получить список файлов: %w", err)
	}
	defer rows.Close()
	items := make([]domain.File, 0)
	for rows.Next() {
		file, scanErr := scanFile(rows)
		if scanErr != nil {
			return domain.FileList{}, fmt.Errorf("прочитать файл списка: %w", scanErr)
		}
		items = append(items, file)
	}
	if err := rows.Err(); err != nil {
		return domain.FileList{}, fmt.Errorf("обойти список файлов: %w", err)
	}

	return domain.FileList{Items: items, Limit: limit, Offset: offset}, nil
}

// SoftDeleteFile помечает файл удалённым и создаёт idempotent GC job/outbox.
func (r *Postgres) SoftDeleteFile(ctx context.Context, id string, purgeAfter time.Time) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("начать soft delete: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var found bool
	active := files.ID.EQ(uuidParam(id)).AND(files.DeletedAt.IS_NULL())
	lock := pg.SELECT(pg.Bool(true)).FROM(files).WHERE(active).FOR(pg.UPDATE())
	if err = queryRow(ctx, tx, lock).Scan(&found); errors.Is(err, pgx.ErrNoRows) {
		return nil
	} else if err != nil {
		return fmt.Errorf("заблокировать файл для удаления: %w", err)
	}
	var bound bool
	if bindingErr := queryRow(ctx, tx, pg.SELECT(activeBinding(uuidParam(id)))).Scan(&bound); bindingErr != nil {
		return fmt.Errorf("проверить bindings: %w", bindingErr)
	}
	if bound {
		return apperror.New(apperror.FileInUse, "файл используется другой сущностью", http.StatusConflict)
	}
	remove := files.UPDATE(files.Status, files.DeletedAt, files.PurgeAfter, files.UpdatedAt).
		SET(fileDeleted, pg.NOW(), pg.TimestampzT(purgeAfter), pg.NOW()).WHERE(active)
	command, err := exec(ctx, tx, remove)
	if err != nil {
		return fmt.Errorf("пометить файл удалённым: %w", err)
	}
	if command.RowsAffected() > 0 {
		purge := jobs.INSERT(jobs.ID, jobs.FileID, jobs.Kind, jobs.AvailableAt).
			VALUES(uuid.NewString(), id, purgeJob, purgeAfter)
		if _, err = exec(ctx, tx, purge); err != nil {
			return fmt.Errorf("создать purge job: %w", err)
		}
		if _, err = exec(ctx, tx, fileEvent(id, "file.deleted", fileIDPayload(id))); err != nil {
			return fmt.Errorf("создать delete event: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("зафиксировать soft delete: %w", err)
	}

	return nil
}

// ResolvePublicFiles одним запросом возвращает ключи готовых публичных WebP.
func (r *Postgres) ResolvePublicFiles(ctx context.Context, ids []string, variantNames []string) ([]domain.PublicFile, error) {
	stmt := pg.SELECT(files.ID, variants.Name, variants.ObjectKey).
		FROM(files.INNER_JOIN(blobs, blobs.ID.EQ(files.BlobID)).INNER_JOIN(variants, variants.BlobID.EQ(blobs.ID))).
		WHERE(pg.AND(files.ID.EQ(pg.ANY(uuidArray(ids))), files.Status.EQ(fileReady), files.Visibility.EQ(public),
			files.Purpose.IN(avatar, catalogLogo, contentImage), blobs.Visibility.EQ(public),
			files.DeletedAt.IS_NULL(), blobs.DeletedAt.IS_NULL(), variants.Name.EQ(pg.ANY(textArray(variantNames))),
			blobs.ScanStatus.EQ(cleanScan), blobs.ScanVerified, variants.Format.EQ(webp),
			variants.ObjectKey.LIKE(pg.Text(domain.PublicVariantPrefix+"%"))))
	rows, err := query(ctx, r.pool, stmt)
	if err != nil {
		return nil, fmt.Errorf("разрешить public media files: %w", err)
	}

	return collectPublicPreviews(rows, ids)
}

func collectPublicPreviews(rows pgx.Rows, ids []string) ([]domain.PublicFile, error) {
	defer rows.Close()
	byID := make(map[string]*domain.PublicFile, len(ids))
	for rows.Next() {
		var fileID, variant, key string
		if err := rows.Scan(&fileID, &variant, &key); err != nil {
			return nil, fmt.Errorf("прочитать public media URL: %w", err)
		}
		item := byID[fileID]
		if item == nil {
			item = &domain.PublicFile{
				FileID: fileID,
				URLs:   make(map[string]string),
			}
			byID[fileID] = item
		}
		item.URLs[variant] = key
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("обойти public media URLs: %w", err)
	}
	result := make([]domain.PublicFile, 0, len(byID))
	for _, id := range ids {
		if item := byID[id]; item != nil {
			result = append(result, *item)
		}
	}

	return result, nil
}

// ReplaceAvatarBinding атомарно заменяет или снимает активную связь пользовательского аватара.
func (r *Postgres) ReplaceAvatarBinding(ctx context.Context, userID string, fileID *string) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("начать avatar binding transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if fileID != nil {
		if guardErr := guardLiveOwner(ctx, tx, userID); guardErr != nil {
			return guardErr
		}
	}
	// Общая блокировка с versioned endpoint закрывает гонку при переходе.
	versionKey := versions.Scope.EQ(avatarScope).AND(versions.EntityID.EQ(uuidParam(userID)))
	ensure := versions.INSERT(versions.Scope, versions.EntityID, versions.ResourceID, versions.Version).
		VALUES(avatarScope, userID, userID, 0).ON_CONFLICT().DO_NOTHING()
	if _, err = exec(ctx, tx, ensure); err != nil {
		return err
	}
	var version int64
	lock := pg.SELECT(versions.Version).FROM(versions).WHERE(versionKey).FOR(pg.UPDATE())
	if err = queryRow(ctx, tx, lock).Scan(&version); err != nil {
		return err
	}
	if version > 0 {
		return apperror.New(apperror.BindingVersionConflict, "versioned avatar binding required", http.StatusConflict)
	}
	if fileID != nil {
		var exists bool
		stmt := pg.SELECT(pg.Bool(true)).FROM(files.INNER_JOIN(blobs, blobs.ID.EQ(files.BlobID))).
			WHERE(pg.AND(files.ID.EQ(uuidParam(*fileID)), files.OwnerUserID.EQ(uuidParam(userID)),
				files.Purpose.EQ(avatar), files.Visibility.EQ(public), files.Status.EQ(fileReady),
				files.DeletedAt.IS_NULL(), blobs.DeletedAt.IS_NULL(), blobs.ScanStatus.EQ(cleanScan), blobs.ScanVerified,
				blobs.Visibility.EQ(public), hasPublicVariant(blobs.ID))).FOR(pg.UPDATE().OF(files, blobs))
		err = queryRow(ctx, tx, stmt).Scan(&exists)
		if errors.Is(err, pgx.ErrNoRows) {
			return apperror.New(apperror.FileNotReady, "аватар не готов или не принадлежит пользователю", http.StatusConflict)
		}
		if err != nil {
			return fmt.Errorf("проверить avatar file: %w", err)
		}
	}
	target := pg.AND(bindings.ServiceName.EQ(usersService), bindings.EntityType.EQ(avatarScope),
		bindings.EntityID.EQ(uuidParam(userID)), bindings.DeletedAt.IS_NULL())
	remove := bindings.UPDATE(bindings.DeletedAt).SET(pg.NOW()).
		WHERE(target.AND(pg.OR(uuidParam(fileID).IS_NULL(), bindings.FileID.NOT_EQ(uuidParam(fileID)))))
	if _, err = exec(ctx, tx, remove); err != nil {
		return fmt.Errorf("снять предыдущий avatar binding: %w", err)
	}
	if fileID != nil {
		attach := bindings.INSERT(bindings.ID, bindings.FileID, bindings.ServiceName, bindings.EntityType, bindings.EntityID, bindings.CreatedBy).
			QUERY(pg.SELECT(uuidParam(uuid.NewString()), uuidParam(*fileID), usersService, avatarScope, uuidParam(userID), uuidParam(userID)).
				WHERE(pg.NOT(pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(bindings).
					WHERE(target.AND(bindings.FileID.EQ(uuidParam(*fileID))))))))
		if _, err = exec(ctx, tx, attach); err != nil {
			return fmt.Errorf("создать avatar binding: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("зафиксировать avatar binding: %w", err)
	}

	return nil
}

type scanner interface {
	Scan(...any) error
}

func scanFile(row scanner) (domain.File, error) {
	var file domain.File
	err := row.Scan(
		&file.ID, &file.OwnerUserID, &file.Purpose, &file.Visibility, &file.OriginalName,
		&file.DeclaredContentType, &file.DetectedContentType, &file.SizeBytes,
		&file.ChecksumSHA256, &file.Status, &file.FailureCode,
		&file.CreatedAt, &file.UpdatedAt, &file.DeletedAt,
	)

	return file, err
}

func selectFile() pg.SelectStatement {
	return pg.SELECT(files.ID, files.OwnerUserID, files.Purpose, files.Visibility, files.OriginalName,
		files.DeclaredContentType, files.DetectedContentType, files.SizeBytes, files.ChecksumSha256,
		files.Status, files.FailureCode, files.CreatedAt, files.UpdatedAt, files.DeletedAt).FROM(files)
}

func selectUploadSession() pg.SelectStatement {
	return pg.SELECT(sessions.FileID, sessions.Mode, sessions.Bucket, sessions.ObjectKey, sessions.MultipartID,
		sessions.ExpectedSize, sessions.ChecksumSha256, sessions.ContentType, sessions.ExpiresAt,
		sessions.CompletedAt, sessions.PartSize)
}

func hasPublicVariant(blobID pg.StringExpression) pg.BoolExpression {
	return pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(variants).
		WHERE(pg.AND(variants.BlobID.EQ(blobID), variants.Format.EQ(webp),
			variants.ObjectKey.LIKE(pg.Text(domain.PublicVariantPrefix+"%")))))
}
