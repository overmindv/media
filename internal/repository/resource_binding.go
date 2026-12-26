package repository

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/media/internal/apperror"
	"github.com/overmindv/media/internal/domain"
)

func (r *Postgres) CheckResourceBindingFiles(ctx context.Context, binding domain.ResourceBinding) error {
	if err := r.guardDeletionSync(); err != nil {
		return err
	}

	return r.checkResourceBindingFiles(ctx, r.pool, binding, false)
}

func (r *Postgres) CatalogLogoBinding(ctx context.Context, id string) (domain.CatalogLogoBinding, error) {
	if err := r.guardDeletionSync(); err != nil {
		return domain.CatalogLogoBinding{}, err
	}
	var state domain.CatalogLogoBinding
	version := pg.SELECT(versions.Version).FROM(versions).
		WHERE(versions.Scope.EQ(logoScope).AND(versions.EntityID.EQ(uuidParam(id))))
	file := pg.SELECT(pg.CAST(bindings.FileID).AS_TEXT()).FROM(bindings).
		WHERE(pg.AND(bindings.ServiceName.EQ(entitiesService), bindings.EntityType.EQ(logoScope),
			bindings.EntityID.EQ(uuidParam(id)), bindings.DeletedAt.IS_NULL()))
	err := queryRow(ctx, r.pool, pg.SELECT(pg.COALESCE(scalar(version), pg.Int64(0)), scalar(file))).Scan(&state.Version, &state.FileID)
	if err != nil {
		return domain.CatalogLogoBinding{}, fmt.Errorf("read catalog logo binding: %w", err)
	}

	return state, nil
}

func (r *Postgres) ReplaceResourceBinding(ctx context.Context, binding domain.ResourceBinding) error {
	if err := r.guardDeletionSync(); err != nil {
		return err
	}
	body, err := json.Marshal(binding.BindingFiles)
	if err != nil {
		return err
	}
	fingerprint := sha256.Sum256(body)

	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if len(binding.FileIDs) > 0 {
			if err := guardLiveOwner(ctx, tx, binding.ActorUserID); err != nil {
				if errors.Is(err, ErrScanCancelled) {
					return apperror.New(apperror.PermissionDenied, "owner unavailable", http.StatusForbidden)
				}

				return err
			}
		}
		scope, entityID := pg.Text(string(binding.Scope)), uuidParam(binding.EntityID)
		ensure := versions.INSERT(versions.Scope, versions.EntityID, versions.ResourceID, versions.Version).
			VALUES(scope, entityID, uuidParam(binding.ResourceID), 0).ON_CONFLICT().DO_NOTHING()
		if _, err := exec(ctx, tx, ensure); err != nil {
			return fmt.Errorf("ensure resource binding version: %w", err)
		}
		versionKey := versions.Scope.EQ(scope).AND(versions.EntityID.EQ(entityID))
		lock := pg.SELECT(versions.ResourceID, versions.Version, versions.RequestHash).FROM(versions).
			WHERE(versionKey).FOR(pg.UPDATE())
		var resourceID string
		var version int64
		var previous []byte
		if err := queryRow(ctx, tx, lock).Scan(&resourceID, &version, &previous); err != nil {
			return fmt.Errorf("lock resource binding version: %w", err)
		}
		if resourceID != binding.ResourceID || (binding.Version == version && !bytes.Equal(previous, fingerprint[:])) {
			return apperror.New(apperror.BindingVersionConflict, "версия привязки уже используется", http.StatusConflict)
		}
		if binding.Version <= version {
			return nil
		}
		if err := r.checkResourceBindingFiles(ctx, tx, binding, true); err != nil {
			return err
		}

		service := pg.Text(binding.Scope.ServiceName())
		fileIDs := uuidArray(binding.FileIDs)
		remove := bindings.UPDATE(bindings.DeletedAt).SET(statementTime).
			WHERE(pg.AND(bindings.ServiceName.EQ(service), bindings.EntityType.EQ(scope), bindings.EntityID.EQ(entityID),
				bindings.DeletedAt.IS_NULL(), pg.NOT(bindings.FileID.EQ(pg.ANY(fileIDs)))))
		if _, err := exec(ctx, tx, remove); err != nil {
			return fmt.Errorf("remove resource bindings: %w", err)
		}
		if len(binding.FileIDs) > 0 {
			attach := bindings.INSERT(bindings.ID, bindings.FileID, bindings.ServiceName, bindings.EntityType, bindings.EntityID, bindings.CreatedBy).
				QUERY(pg.SELECT(randomUUID, pg.Func("unnest", fileIDs), service, scope, entityID, uuidParam(binding.ActorUserID))).
				ON_CONFLICT(bindings.FileID, bindings.ServiceName, bindings.EntityType, bindings.EntityID).
				WHERE(bindings.DeletedAt.IS_NULL()).DO_NOTHING()
			if _, err := exec(ctx, tx, attach); err != nil {
				return fmt.Errorf("attach resource files: %w", err)
			}
		}
		advance := versions.UPDATE(versions.Version, versions.RequestHash).
			SET(pg.Int64(binding.Version), pg.Bytea(fingerprint[:])).WHERE(versionKey)
		if _, err := exec(ctx, tx, advance); err != nil {
			return fmt.Errorf("advance resource binding version: %w", err)
		}

		return nil
	})
}

func (r *Postgres) checkResourceBindingFiles(ctx context.Context, q rowQuerier, binding domain.ResourceBinding, lock bool) error {
	if len(binding.FileIDs) == 0 {
		return nil
	}
	source := bindings.AS("source")
	sourceVersion := versions.AS("source_version")
	inherited := pg.EXISTS(pg.SELECT(pg.Int32(1)).
		FROM(source.INNER_JOIN(sourceVersion, pg.AND(sourceVersion.Scope.EQ(revisionScope),
			sourceVersion.EntityID.EQ(source.EntityID)))).
		WHERE(pg.AND(source.ServiceName.EQ(contentService), source.EntityType.EQ(revisionScope),
			source.EntityID.EQ(uuidParam(optionalBindingID(binding.InheritFromRevisionID))), source.FileID.EQ(files.ID),
			source.DeletedAt.IS_NULL(), sourceVersion.ResourceID.EQ(uuidParam(optionalBindingID(binding.ResourceID))))))
	owned := files.OwnerUserID.EQ(uuidParam(binding.ActorUserID))
	authorized := pg.CASE(pg.Text(string(binding.Scope))).
		WHEN(avatarScope).THEN(pg.AND(files.Purpose.EQ(avatar), files.Visibility.EQ(public), owned,
		blobs.Visibility.EQ(public), blobs.ScanVerified, hasPublicVariant(blobs.ID))).
		WHEN(logoScope).THEN(pg.AND(files.Purpose.EQ(catalogLogo), files.Visibility.EQ(public), owned)).
		WHEN(revisionScope).THEN(pg.AND(files.Purpose.IN(contentImage, attachment, archive), owned.OR(inherited))).
		ELSE(pg.Bool(false))
	eligible := pg.SELECT(files.ID).FROM(files.INNER_JOIN(blobs, blobs.ID.EQ(files.BlobID))).
		WHERE(pg.AND(files.ID.EQ(pg.ANY(uuidArray(binding.FileIDs))), files.Status.EQ(fileReady),
			files.DeletedAt.IS_NULL(), pg.NOT(erasedOwner(files.OwnerUserID)), blobs.ScanStatus.EQ(cleanScan), blobs.DeletedAt.IS_NULL(),
			blobs.ScanVerified.OR(pg.Bool(r.allowUnscannedLocal)), pg.BoolExp(authorized))).
		ORDER_BY(files.ID.ASC())
	if lock {
		eligible.FOR(pg.UPDATE().OF(files, blobs))
	}
	var count int
	err := queryRow(ctx, q, pg.SELECT(pg.COUNT(pg.STAR)).FROM(eligible.AsTable("eligible"))).Scan(&count)
	if err != nil {
		return fmt.Errorf("check resource files: %w", err)
	}
	if count != len(binding.FileIDs) {
		return apperror.New(apperror.FileNotReady, "файл недоступен для привязки", http.StatusConflict)
	}

	return nil
}

func optionalBindingID(id string) any {
	if id == "" {
		return nil
	}

	return id
}
