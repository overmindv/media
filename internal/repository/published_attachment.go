package repository

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/media/internal/apperror"
	"github.com/overmindv/media/internal/domain"
)

func (r *Postgres) PublishedAttachmentKey(ctx context.Context, ref domain.PublishedAttachmentRef) (string, error) {
	if err := r.guardDeletionSync(); err != nil {
		return "", err
	}
	publicPrefix := pg.Text(domain.PublicVariantPrefix + "%")
	prefix := pg.CASE().WHEN(blobs.Visibility.EQ(public)).THEN(publicPrefix).ELSE(pg.Text("variants/private/%"))
	preview := pg.LATERAL(pg.SELECT(variants.ObjectKey).FROM(variants).
		WHERE(pg.AND(files.Purpose.EQ(contentImage), variants.BlobID.EQ(blobs.ID), variants.Format.EQ(webp),
			variants.Name.IN(pg.Text("w128"), pg.Text("w320"), pg.Text("w768"), pg.Text("w1440")),
			variants.ObjectKey.LIKE(pg.StringExp(prefix)), variants.ObjectKey.LIKE(pg.Text("%.webp")))).
		ORDER_BY(variants.Width.DESC(), variants.Name.ASC()).LIMIT(1)).AS("preview")
	objectKey := pg.CASE().
		WHEN(files.Purpose.EQ(contentImage)).THEN(pg.COALESCE(variants.ObjectKey.From(preview), pg.Text(""))).
		WHEN(blobs.ObjectKey.LIKE(pg.Text("originals/verified/%"))).THEN(blobs.ObjectKey).
		ELSE(pg.Text(""))
	stmt := pg.SELECT(objectKey).
		FROM(versions.INNER_JOIN(bindings, pg.AND(bindings.EntityID.EQ(versions.EntityID), bindings.EntityType.EQ(versions.Scope))).
			INNER_JOIN(files, files.ID.EQ(bindings.FileID)).INNER_JOIN(blobs, blobs.ID.EQ(files.BlobID)).
			LEFT_JOIN(preview, pg.Bool(true))).
		WHERE(pg.AND(versions.Scope.EQ(revisionScope), versions.EntityID.EQ(uuidParam(ref.RevisionID)),
			versions.ResourceID.EQ(uuidParam(ref.MaterialID)), versions.Version.GT(pg.Int64(0)),
			bindings.ServiceName.EQ(contentService), bindings.FileID.EQ(uuidParam(ref.FileID)), bindings.DeletedAt.IS_NULL(),
			files.Purpose.IN(contentImage, attachment, archive), files.Status.EQ(fileReady), files.DeletedAt.IS_NULL(),
			pg.NOT(erasedOwner(files.OwnerUserID)),
			files.Visibility.EQ(blobs.Visibility), blobs.ScanStatus.EQ(cleanScan), blobs.ScanVerified, blobs.DeletedAt.IS_NULL()))
	var key string
	err := queryRow(ctx, r.pool, stmt).Scan(&key)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && key == "") {
		return "", apperror.New(apperror.FileNotFound, "вложение недоступно", http.StatusNotFound)
	}
	if err != nil {
		return "", fmt.Errorf("find published attachment: %w", err)
	}

	return key, nil
}
