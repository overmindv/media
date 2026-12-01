package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/media/internal/config"
	"github.com/overmindv/media/internal/domain"
	"github.com/overmindv/media/internal/privacy"
	"github.com/overmindv/media/internal/repair"
	"github.com/overmindv/media/internal/repairrun"
	"github.com/overmindv/media/internal/repository"
	"github.com/overmindv/media/internal/storage"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out, errOut io.Writer) error {
	flags := flag.NewFlagSet("media-repair", flag.ContinueOnError)
	flags.SetOutput(errOut)
	observe := flags.Bool("observe", false, "persist a bounded observation")
	apply := flags.Bool("apply", false, "apply an aged observation")
	prefix := flags.String("prefix", "originals/", "originals/, variants/ or public/verified/variants/")
	after := flags.String("after", "", "resume after this key")
	limit := flags.Int("limit", repair.BatchSize, "maximum keys per invocation (1-20)")
	grace := flags.Duration("grace", time.Hour, "minimum observation age")
	retention := flags.Duration("retention", 7*24*time.Hour, "minimum unreferenced retention")
	if err := flags.Parse(args); err != nil {
		return err
	}
	local := os.Getenv("ENV") == "local" || os.Getenv("ENV") == "test"
	if flags.NArg() != 0 || *observe == *apply || *limit < 1 || *limit > repair.BatchSize ||
		*grace < time.Second || *retention < time.Second || (!local && (*grace < time.Hour || *retention < 7*24*time.Hour)) {
		return fmt.Errorf("invalid repair limits or mode; use media-reconcile for a read-only scan")
	}
	if (*prefix != "originals/" && *prefix != "variants/" && *prefix != domain.PublicVariantPrefix) ||
		(*after != "" && (!*observe || !strings.HasPrefix(*after, *prefix) || !repair.ValidKey(*after))) {
		return fmt.Errorf("invalid repair scope")
	}
	if os.Getenv("MEDIA_REPAIR_ENABLED") != "true" {
		return fmt.Errorf("media repair is disabled")
	}
	dsn := os.Getenv("MEDIA_REPAIR_DATABASE_URL")
	bucket := os.Getenv("MEDIA_REPAIR_BUCKET")
	endpoint := os.Getenv("MEDIA_REPAIR_S3_ENDPOINT")
	address, err := url.Parse(endpoint)
	if err != nil || address.Hostname() == "" || address.User != nil || address.RawQuery != "" || address.Fragment != "" ||
		(address.Scheme != "https" && (!local || address.Scheme != "http")) || dsn == "" || bucket == "" {
		return fmt.Errorf("explicit repair database, bucket and HTTPS object storage are required")
	}
	access, secret := os.Getenv("MEDIA_REPAIR_S3_ACCESS_KEY"), os.Getenv("MEDIA_REPAIR_S3_SECRET_KEY")
	if access == "" || secret == "" {
		return fmt.Errorf("dedicated repair object storage credentials are required")
	}
	client, err := privacy.NewClient(os.Getenv("MEDIA_REPAIR_USERS_URL"), os.Getenv("MEDIA_REPAIR_USERS_TOKEN"), local)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("invalid repair database configuration")
	}
	defer pool.Close()
	objects, err := storage.NewS3(ctx, config.S3{Region: "us-east-1", Endpoint: endpoint, PublicEndpoint: endpoint,
		MediaBucket: bucket, PathStyle: true, AccessKey: access, SecretKey: secret})
	if err != nil {
		return fmt.Errorf("repair object storage unavailable")
	}
	if verifyErr := objects.VerifyRepairBucket(ctx, bucket); verifyErr != nil {
		return fmt.Errorf("repair requires an accessible versioned bucket")
	}
	repo := repository.New(pool, false)
	if syncErr := privacy.Sync(ctx, client, repo, 20, time.Now().UTC()); syncErr != nil {
		return fmt.Errorf("deletion ledger is incomplete or unavailable")
	}
	for batch := 0; batch < 20; batch++ {
		if _, eraseErr := repo.EraseOwnerBatch(ctx, time.Now().UTC(), *retention); eraseErr != nil {
			return fmt.Errorf("owner tombstone application failed")
		}
	}
	runner := repairrun.Runner{Repository: repo, Objects: objects, Bucket: bucket, Now: func() time.Time { return time.Now().UTC() },
		Grace: *grace, Retention: *retention}
	var result repairrun.Summary
	if *observe {
		result, err = runner.Observe(ctx, *prefix, *after, *limit)
	} else {
		result, err = runner.Apply(ctx, *prefix, *limit)
	}
	if err != nil {
		return fmt.Errorf("repair did not finish; inspect the audit before retry")
	}
	requests, err := repo.PendingOwnerAcknowledgements(ctx)
	if err != nil {
		return fmt.Errorf("deletion acknowledgement state unavailable")
	}
	for _, request := range requests {
		if ackErr := client.Acknowledge(ctx, request, "policy_pending"); ackErr != nil {
			return fmt.Errorf("deletion acknowledgement failed")
		}
	}

	return json.NewEncoder(out).Encode(result)
}
