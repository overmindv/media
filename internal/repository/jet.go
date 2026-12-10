package repository

import (
	"context"
	"strings"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/overmindv/media/internal/adapter/postgres/generated/table"
	"github.com/overmindv/media/internal/domain"
)

var (
	files      = table.Files.FromSchema("")
	sessions   = table.UploadSessions.FromSchema("")
	blobs      = table.Blobs.FromSchema("")
	variants   = table.BlobVariants.FromSchema("")
	bindings   = table.FileBindings.FromSchema("")
	versions   = table.ResourceBindingVersions.FromSchema("")
	jobs       = table.MediaJobs.FromSchema("")
	jobObjects = table.MediaJobObjects.FromSchema("")
	outbox     = table.OutboxEvents.FromSchema("")
	quotas     = table.MediaUserQuota.FromSchema("")

	// Фиксированные значения нужны PostgreSQL для вывода предикатов частичных индексов.
	filePending     = pg.NewEnumValue(string(domain.StatusPendingUpload))
	fileQuarantined = pg.NewEnumValue(string(domain.StatusQuarantined))
	fileProcessing  = pg.NewEnumValue(string(domain.StatusProcessing))
	fileReady       = pg.NewEnumValue(string(domain.StatusReady))
	fileRejected    = pg.NewEnumValue(string(domain.StatusRejected))
	fileDeleted     = pg.NewEnumValue(string(domain.StatusDeleted))
	avatar          = pg.NewEnumValue(string(domain.PurposeAvatar))
	catalogLogo     = pg.NewEnumValue(string(domain.PurposeCatalogLogo))
	contentImage    = pg.NewEnumValue(string(domain.PurposeContentImage))
	attachment      = pg.NewEnumValue(string(domain.PurposeAttachment))
	archive         = pg.NewEnumValue(string(domain.PurposeArchive))
	public          = pg.NewEnumValue(string(domain.VisibilityPublic))

	jobPending    = pg.NewEnumValue("pending")
	jobRunning    = pg.NewEnumValue("running")
	jobFailed     = pg.NewEnumValue("failed")
	scanJob       = pg.NewEnumValue("scan_and_process")
	purgeJob      = pg.NewEnumValue("purge")
	uploadCleanup = pg.NewEnumValue("cleanup_upload")
	cleanScan     = pg.NewEnumValue("clean")
	webp          = pg.NewEnumValue("webp")

	avatarScope     = pg.NewEnumValue(string(domain.BindingUserAvatar))
	logoScope       = pg.NewEnumValue(string(domain.BindingCatalogLogo))
	revisionScope   = pg.NewEnumValue(string(domain.BindingContentRevision))
	usersService    = pg.NewEnumValue("users")
	entitiesService = pg.NewEnumValue("entities")
	contentService  = pg.NewEnumValue("content")

	statementTime = pg.TimestampzExp(pg.Func("statement_timestamp"))
	randomUUID    = pg.StringExp(pg.Func("gen_random_uuid"))
)

type sqlStatement interface {
	Sql() (string, []any)
}

type rowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func queryRow(ctx context.Context, db rowQuerier, stmt sqlStatement) pgx.Row {
	sql, args := stmt.Sql()

	return db.QueryRow(ctx, sql, args...)
}

func query(ctx context.Context, db interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, stmt sqlStatement) (pgx.Rows, error) {
	sql, args := stmt.Sql()

	return db.Query(ctx, sql, args...)
}

func exec(ctx context.Context, db interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, stmt sqlStatement) (pgconn.CommandTag, error) {
	sql, args := stmt.Sql()

	return db.Exec(ctx, sql, args...)
}

func uuidParam(id any) pg.StringExpression {
	return pg.RawString("#id::uuid", pg.RawArgs{"#id": id})
}

func uuidArray(ids []string) pg.Array[pg.StringExpression] {
	return pg.ArrayExp[pg.StringExpression](pg.Raw("#ids::uuid[]", pg.RawArgs{"#ids": ids}))
}

func textArray(values []string) pg.Array[pg.StringExpression] {
	return pg.ArrayExp[pg.StringExpression](pg.Raw("#values::text[]", pg.RawArgs{"#values": values}))
}

func startsWith(column pg.StringExpression, prefix string) pg.BoolExpression {
	return pg.BoolExp(pg.Func("starts_with", column, pg.Text(prefix)))
}

func activeBinding(fileID pg.StringExpression) pg.BoolExpression {
	return pg.EXISTS(pg.SELECT(pg.Int32(1)).FROM(bindings).
		WHERE(bindings.FileID.EQ(fileID).AND(bindings.DeletedAt.IS_NULL())))
}

func rejectedEvent(from pg.ReadableTable, fileID, code pg.StringExpression) pg.InsertStatement {
	return outbox.INSERT(outbox.ID, outbox.AggregateType, outbox.AggregateID, outbox.EventType, outbox.Payload).
		QUERY(pg.SELECT(randomUUID, pg.Text("file"), fileID, pg.Text("file.rejected"),
			pg.Func("jsonb_build_object", pg.Text(fileIDField), pg.CAST(fileID).AS_TEXT(), pg.Text("code"), code)).
			FROM(from))
}

func fileEvent(id, eventType string, payload pg.Expression) pg.InsertStatement {
	return outbox.INSERT(outbox.ID, outbox.AggregateType, outbox.AggregateID, outbox.EventType, outbox.Payload).
		VALUES(uuid.NewString(), pg.Text("file"), uuidParam(id), pg.Text(eventType), payload)
}

func fileIDPayload(id string) pg.Expression {
	return pg.Func("jsonb_build_object", pg.Text(fileIDField), pg.CAST(uuidParam(id)).AS_TEXT())
}

// Jet 2.15 поддерживает AS и AS NOT MATERIALIZED. Эти запросы явно
// материализуют первый CTE, чтобы сохранить границы выборки PostgreSQL.
type firstCTEMaterialized struct {
	pg.Statement
}

func (s firstCTEMaterialized) Sql() (string, []any) {
	sql, args := s.Statement.Sql()
	const as = " AS ("
	if !strings.Contains(sql, as) {
		panic("Jet CTE serialization changed")
	}

	return strings.Replace(sql, as, " AS MATERIALIZED (", 1), args
}

func scalar(stmt pg.SelectStatement) pg.Expression {
	return pg.CustomExpression(pg.Token("("), stmt, pg.Token(")"))
}
