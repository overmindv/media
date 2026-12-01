package config

import (
	"strings"
	"testing"
)

func TestDeletionSyncValidatesIndependentCredentials(t *testing.T) {
	t.Setenv("ENV", "test")
	t.Setenv("MEDIA_GATEWAY_TOKEN", "fixture-gateway")
	t.Setenv("MEDIA_USERS_TOKEN", "fixture-users")
	t.Setenv("MEDIA_ENABLE_DELETION_SYNC", "true")
	t.Setenv("MEDIA_USERS_PRIVACY_URL", "http://users")
	t.Setenv("MEDIA_USERS_PRIVACY_TOKEN", "")
	if _, err := Load(); err == nil {
		t.Error("missing privacy credentials accepted")
	}
	t.Setenv("MEDIA_USERS_PRIVACY_TOKEN", strings.Repeat("fixture-", 4))
	if cfg, err := Load(); err != nil || !cfg.EnableDeletionSync {
		t.Fatal("valid deletion sync rejected", err)
	}
	t.Setenv("MEDIA_ENABLE_DELETION_SYNC", "invalid")
	if _, err := Load(); err == nil {
		t.Error("invalid deletion sync flag accepted")
	}
}
