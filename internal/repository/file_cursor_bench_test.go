//go:build component

package repository

import (
	"fmt"
	"testing"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/overmindv/media/internal/domain"
)

func fileBenchmarkPosition(index int) *domain.FilePosition {
	return &domain.FilePosition{
		CreatedAt: filePageBenchmarkStart.Add(time.Duration(index) * time.Second),
		ID:        fmt.Sprintf("00000000-0000-4000-8000-%012d", index),
	}
}

func BenchmarkFileListCursor(b *testing.B) {
	repo, owner := filePageBenchmarkRepository(b)
	for _, fixture := range []struct {
		name   string
		status string
		after  *domain.FilePosition
	}{
		{
			name: "first",
		},
		{
			name:  "deep",
			after: fileBenchmarkPosition(10001),
		},
		{
			name:   "rare_status_deep",
			status: "processing",
			after:  fileBenchmarkPosition(10100),
		},
	} {
		b.Run(fixture.name, func(b *testing.B) {
			samples := make([]time.Duration, 0, 1024)
			b.ReportAllocs()
			for b.Loop() {
				started := time.Now()
				items, err := repo.ListFilesPage(b.Context(), owner, fixture.status, 20, fixture.after)
				elapsed := time.Since(started)
				if err != nil || len(items) != 21 {
					b.Fatal("cursor fixture page failed", len(items), err)
				}
				if len(samples) < cap(samples) {
					samples = append(samples, elapsed)
				}
			}
			reportFilePageSamples(b, samples)
		})
	}
}

func BenchmarkFileListPlans(b *testing.B) {
	repo, owner := filePageBenchmarkRepository(b)
	for _, fixture := range []struct {
		name   string
		status string
		offset int
		after  *domain.FilePosition
	}{
		{
			name: "first",
		},
		{
			name:   "deep",
			offset: 90000,
			after:  fileBenchmarkPosition(10001),
		},
		{
			name:   "rare_status_deep",
			status: "processing",
			offset: 900,
			after:  fileBenchmarkPosition(10100),
		},
	} {
		// Старый запрос сохранен для сравнения планов до OVM-372.
		old := selectFile().WHERE(pg.AND(files.OwnerUserID.EQ(uuidParam(owner)), files.DeletedAt.IS_NULL(),
			pg.NOT(erasedOwner(files.OwnerUserID)),
			pg.OR(pg.Text(fixture.status).EQ(pg.Text("")), files.Status.EQ(pg.Text(fixture.status))))).
			ORDER_BY(files.CreatedAt.DESC()).OFFSET(int64(fixture.offset)).FETCH_FIRST(pg.Int(20)).ROWS_ONLY()
		for _, entry := range []struct {
			name      string
			statement pg.SelectStatement
		}{
			{
				name:      "baseline",
				statement: old,
			},
			{
				name:      "offset",
				statement: fileListStatement(fileListCondition(owner, fixture.status), 20).OFFSET(int64(fixture.offset)),
			},
			{
				name:      "cursor",
				statement: fileCursorStatement(owner, fixture.status, 20, fixture.after),
			},
		} {
			sql, args := entry.statement.Sql()
			rows, err := repo.pool.Query(b.Context(), "EXPLAIN (ANALYZE, BUFFERS, SETTINGS) "+sql, args...)
			if err != nil {
				b.Fatal(err)
			}
			b.Log(fixture.name, entry.name)
			for rows.Next() {
				var line string
				if err = rows.Scan(&line); err != nil {
					rows.Close()
					b.Fatal(err)
				}
				b.Log(line)
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				b.Fatal(err)
			}
		}
	}
	rows, err := repo.pool.Query(b.Context(), `SELECT indexrelname, pg_relation_size(indexrelid) FROM pg_stat_user_indexes WHERE schemaname=current_schema() AND relname='files' ORDER BY indexrelname`)
	if err != nil {
		b.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var size int64
		if err := rows.Scan(&name, &size); err != nil {
			b.Fatal(err)
		}
		b.Log("index bytes", name, size)
	}
	if err := rows.Err(); err != nil {
		b.Fatal(err)
	}
}
