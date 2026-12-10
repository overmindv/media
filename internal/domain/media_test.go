package domain

import "testing"

func TestFileAccess(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		visibility Visibility
		actor      Actor
		want       bool
	}{
		{name: "anonymous public access", visibility: VisibilityPublic, want: true},
		{
			name:       "private access by another user",
			visibility: VisibilityPrivate,
			actor: Actor{
				UserID: "other",
			},
		},
		{
			name:       "private access by owner",
			visibility: VisibilityPrivate,
			actor: Actor{
				UserID: "owner",
			},
			want: true,
		},
		{
			name:       "private access by admin",
			visibility: VisibilityPrivate,
			actor: Actor{
				UserID: "admin-id",
				Roles:  []string{"admin"},
			},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			file := File{
				Visibility:  tt.visibility,
				Status:      StatusReady,
				OwnerUserID: "owner",
			}
			if got := file.CanRead(tt.actor); got != tt.want {
				t.Errorf("CanRead() = %t, want %t", got, tt.want)
			}
		})
	}
}
