package service

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/overmindv/media/internal/domain"
)

var ErrMultipartMissing = errors.New("multipart upload no longer exists")

type Repository interface {
	Ping(context.Context) error
	CreateUpload(context.Context, domain.File, domain.UploadSession, domain.UploadQuota) error
	SetMultipartID(context.Context, string, string) error
	FailUploadIntent(context.Context, string) error
	GetFile(context.Context, string) (domain.File, error)
	GetUploadSession(context.Context, string) (domain.UploadSession, error)
	GetObjectKey(context.Context, string, string) (string, error)
	CompleteUpload(context.Context, string, func(context.Context, domain.UploadSession) (string, error)) (domain.File, error)
	ListFiles(context.Context, string, string, int, int) (domain.FileList, error)
	ListFilesPage(context.Context, string, string, int, *domain.FilePosition) ([]domain.File, error)
	SoftDeleteFile(context.Context, string, time.Time) error
	ResolvePublicFiles(context.Context, []string, []string) ([]domain.PublicFile, error)
	ReplaceAvatarBinding(context.Context, string, *string) error
	CheckResourceBindingFiles(context.Context, domain.ResourceBinding) error
	ReplaceResourceBinding(context.Context, domain.ResourceBinding) error
	CatalogLogoBinding(context.Context, string) (domain.CatalogLogoBinding, error)
	PublishedAttachmentKey(context.Context, domain.PublishedAttachmentRef) (string, error)
}

type ObjectInfo struct {
	SizeBytes   int64
	Checksum    string
	ContentType string
}

type ObjectStorage interface {
	Ping(context.Context) error
	PresignPost(context.Context, string, string, string, int64, time.Duration) (string, map[string]string, error)
	CreateMultipart(context.Context, string, string, string) (string, error)
	PresignPart(context.Context, string, string, string, int32, int64, time.Duration) (string, error)
	CompleteMultipart(context.Context, string, string, string, []domain.CompletedPart) error
	AbortMultipart(context.Context, string, string, string) error
	Head(context.Context, string, string) (ObjectInfo, error)
	PresignGet(context.Context, string, string, time.Duration, bool) (string, error)
	Get(context.Context, string, string) (io.ReadCloser, error)
	Put(context.Context, string, string, string, io.Reader, int64) error
	Copy(context.Context, string, string, string, string, string) error
	Delete(context.Context, string, string) error
}
