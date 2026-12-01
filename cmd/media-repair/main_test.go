package main

import (
	"io"
	"testing"
)

func TestRepairNeedsExplicitModeAndEnableFlag(t *testing.T) {
	t.Setenv("MEDIA_REPAIR_ENABLED", "")
	t.Setenv("ENV", "prod")
	for _, args := range [][]string{nil, {"--observe", "--apply"}, {"--observe"}, {"--apply", "--limit=21"},
		{"--observe", "--grace=1s"}, {"--apply", "--retention=1s"}, {"--observe", "--prefix=uploads/"},
		{"--apply", "--after=originals/key"}} {
		if err := run(t.Context(), args, io.Discard, io.Discard); err == nil {
			t.Error("unsafe repair invocation accepted", args)
		}
	}
}
