//go:build component

package worker

import (
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/overmindv/media/internal/config"
	"github.com/overmindv/media/internal/repository"
	"github.com/overmindv/media/internal/testutil"
)

func BenchmarkWorkerProcessLocal(b *testing.B) {
	pool := testutil.Postgres(b)
	repo := repository.New(pool, true)
	objects := scanStore{
		data: make(map[string]string),
	}
	processor := NewProcessor(repo, objects, nil, config.Config{
		AllowUnscannedLocal: true,
		S3: config.S3{
			MediaBucket: "media",
		},
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	data := cleanPDF + strings.Repeat("x", 8192)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		queuePDF(b, repo, objects.data, data)
		if _, err := processor.runOne(b.Context()); err != nil {
			b.Error(err)

			return
		}
	}
}
