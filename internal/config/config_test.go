package config

import (
	"os"
	"testing"
	"time"
)

func TestWorkerJobTimeout(t *testing.T) {
	t.Setenv("MEDIA_INTERNAL_TOKEN", "test-token")
	t.Setenv("MEDIA_WORKER_JOB_TIMEOUT", "")
	if err := os.Unsetenv("MEDIA_WORKER_JOB_TIMEOUT"); err != nil {
		t.Error(err)

		return
	}
	cfg, err := Load()
	if err != nil || cfg.WorkerJobTimeout != DefaultWorkerJobTimeout {
		t.Errorf("default worker timeout: %v", err)
	}
	for _, tc := range []struct {
		value string
		want  time.Duration
	}{
		{"30m", 30 * time.Minute}, {"750ms", 750 * time.Millisecond},
		{"", 0}, {"0", 0}, {"-1s", 0}, {"soon", 0}, {"999999999999999999h", 0},
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv("MEDIA_WORKER_JOB_TIMEOUT", tc.value)
			cfg, err := Load()
			if tc.want == 0 {
				if err == nil {
					t.Error("invalid worker timeout accepted")
				}

				return
			}
			if err != nil || cfg.WorkerJobTimeout != tc.want {
				t.Errorf("worker timeout override: %v", err)
			}
		})
	}
}

func TestWorkerBatchPolicy(t *testing.T) {
	t.Setenv("MEDIA_INTERNAL_TOKEN", "test-token")
	for _, key := range []string{"MEDIA_WORKER_BATCH_MAX_JOBS", "MEDIA_WORKER_BATCH_MAX_TIME"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Error(err)

			return
		}
	}
	for _, tc := range []struct {
		name  string
		value string
		valid bool
	}{
		{"MEDIA_WORKER_BATCH_MAX_JOBS", "1", true},
		{"MEDIA_WORKER_BATCH_MAX_JOBS", "64", true},
		{"MEDIA_WORKER_BATCH_MAX_JOBS", "0", false},
		{"MEDIA_WORKER_BATCH_MAX_JOBS", "65", false},
		{"MEDIA_WORKER_BATCH_MAX_JOBS", "-1", false},
		{"MEDIA_WORKER_BATCH_MAX_JOBS", "many", false},
		{"MEDIA_WORKER_BATCH_MAX_JOBS", "", false},
		{"MEDIA_WORKER_BATCH_MAX_TIME", "10ms", true},
		{"MEDIA_WORKER_BATCH_MAX_TIME", "5s", true},
		{"MEDIA_WORKER_BATCH_MAX_TIME", "0", false},
		{"MEDIA_WORKER_BATCH_MAX_TIME", "-1s", false},
		{"MEDIA_WORKER_BATCH_MAX_TIME", "6s", false},
		{"MEDIA_WORKER_BATCH_MAX_TIME", "soon", false},
		{"MEDIA_WORKER_BATCH_MAX_TIME", "", false},
	} {
		t.Run(tc.name+"="+tc.value, func(t *testing.T) {
			t.Setenv(tc.name, tc.value)
			_, err := Load()
			if (err == nil) != tc.valid {
				t.Errorf("batch policy value=%s, valid=%t, %v", tc.value, tc.valid, err)
			}
		})
	}
	cfg, err := Load()
	if err != nil || cfg.WorkerBatchMaxJobs != DefaultWorkerBatchMaxJobs || cfg.WorkerBatchMaxTime != DefaultWorkerBatchMaxTime {
		t.Errorf("batch defaults changed: %v", err)
	}
}

func TestLocalScanBypass(t *testing.T) {
	t.Setenv("MEDIA_INTERNAL_TOKEN", "test-token")
	for _, tc := range []struct {
		name      string
		env       string
		flag      string
		want      bool
		wantError bool
	}{
		{
			name: "strict by default in local",
			env:  "local",
			flag: "false",
		},
		{
			name: "explicit local bypass",
			env:  "local",
			flag: "true",
			want: true,
		},
		{
			name:      "production cannot bypass",
			env:       "production",
			flag:      "true",
			wantError: true,
		},
		{
			name:      "environment is required",
			flag:      "true",
			wantError: true,
		},
		{
			name:      "typo fails startup",
			env:       "local",
			flag:      "tru",
			wantError: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("ENV", tc.env)
			t.Setenv("MEDIA_ALLOW_UNSCANNED_LOCAL", tc.flag)
			got, err := Load()
			if (err != nil) != tc.wantError || got.AllowUnscannedLocal != tc.want {
				t.Errorf("bypass = %t, err = %v", got.AllowUnscannedLocal, err)
			}
		})
	}
}
