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

func TestLocalScanBypass(t *testing.T) {
	t.Setenv("MEDIA_INTERNAL_TOKEN", "test-token")
	for _, tc := range []struct {
		name, env, flag string
		want, wantError bool
	}{
		{name: "strict by default in local", env: "local", flag: "false"},
		{name: "explicit local bypass", env: "local", flag: "true", want: true},
		{name: "production cannot bypass", env: "production", flag: "true", wantError: true},
		{name: "environment is required", flag: "true", wantError: true},
		{name: "typo fails startup", env: "local", flag: "tru", wantError: true},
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
