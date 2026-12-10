package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/overmindv/media/internal/apperror"
)

func testUploadLimiter(capacity, limit int) (*uploadLimiter, *time.Time) {
	now := time.Unix(100, 0)
	limiter := newUploadLimiter(limit, time.Minute)
	limiter.capacity = capacity
	limiter.now = func() time.Time { return now }

	return limiter, &now
}

func checkLimiterState(t *testing.T, limiter *uploadLimiter) {
	t.Helper()
	limiter.mutex.Lock()
	defer limiter.mutex.Unlock()
	if len(limiter.items) > limiter.capacity || limiter.windows.Len() != len(limiter.items) {
		t.Fatal("limiter exceeded capacity or lost queue entries")
	}
	seen := make(map[string]bool)
	var previous time.Time
	for element := limiter.windows.Front(); element != nil; element = element.Next() {
		item := element.Value.(*uploadWindow)
		if seen[item.key] || limiter.items[item.key] != element || len(item.key) > uploadLimiterKeyBytes || item.count < 1 {
			t.Error("limiter queue and index diverged")
		}
		if !previous.IsZero() && item.started.Before(previous) {
			t.Error("window expiration order changed")
		}
		seen[item.key] = true
		previous = item.started
	}
}

func TestUploadLimiterFixedWindow(t *testing.T) {
	t.Parallel()
	limiter, now := testUploadLimiter(2, 2)
	for _, want := range []bool{true, true, false} {
		if got := limiter.Allow("first"); got != want {
			t.Fatal("fixed-window counter was not enforced")
		}
	}
	*now = now.Add(time.Minute - time.Nanosecond)
	if limiter.Allow("first") {
		t.Error("window reset before its boundary")
	}
	if !limiter.Allow("second") {
		t.Fatal("independent user was rejected")
	}
	*now = now.Add(time.Nanosecond)
	for _, want := range []bool{true, true, false} {
		if got := limiter.Allow("first"); got != want {
			t.Error("window did not reset exactly once at its boundary")
		}
	}
	if !limiter.Allow("second") || limiter.Allow("second") {
		t.Error("another user's window was reset")
	}
	checkLimiterState(t, limiter)
}

func TestUploadLimiterCapacityPreservesActiveCounters(t *testing.T) {
	t.Parallel()
	limiter, now := testUploadLimiter(2, 2)
	limiter.Allow("first")
	limiter.Allow("first")
	limiter.Allow("second")
	for i := range 100 {
		if limiter.Allow("new-" + strconv.Itoa(i)) {
			t.Error("full limiter admitted a new key")
		}
	}
	if limiter.Allow("first") || !limiter.Allow("second") || limiter.Allow("second") {
		t.Error("new keys evicted or reset an active window")
	}
	*now = now.Add(time.Minute)
	if !limiter.Allow("next") || len(limiter.items) != 1 {
		t.Error("expired windows did not release capacity")
	}
	checkLimiterState(t, limiter)
}

func TestUploadLimiterCleanupIsBounded(t *testing.T) {
	t.Parallel()
	const count = 2*uploadLimiterCleanupBatch + 1
	limiter, now := testUploadLimiter(count, 1)
	for i := range count {
		limiter.Allow("user-" + strconv.Itoa(i))
	}
	*now = now.Add(time.Minute)
	last := "user-" + strconv.Itoa(count-1)
	if !limiter.Allow(last) || len(limiter.items) != count-uploadLimiterCleanupBatch {
		t.Fatal("renewal did not preserve its window and bounded cleanup")
	}
	if limiter.Allow(last) {
		t.Error("renewed window lost its counter")
	}
	if !limiter.Allow("next") || len(limiter.items) != 2 {
		t.Error("next request did not continue bounded cleanup")
	}
	checkLimiterState(t, limiter)
}

func TestUploadLimiterRenewsPendingExpiredWindow(t *testing.T) {
	t.Parallel()
	const count = 2*uploadLimiterCleanupBatch + 1
	limiter, now := testUploadLimiter(count, 1)
	for i := range count {
		limiter.Allow("user-" + strconv.Itoa(i))
	}
	*now = now.Add(time.Minute)
	if !limiter.Allow("next") || len(limiter.items) != count-uploadLimiterCleanupBatch+1 {
		t.Fatal("new key did not leave a bounded expired backlog")
	}
	key := "user-" + strconv.Itoa(count-1)
	if !limiter.Allow(key) || len(limiter.items) != 2 || limiter.Allow(key) || limiter.Allow("next") {
		t.Error("pending expired window was lost or reset after partial cleanup")
	}
	checkLimiterState(t, limiter)
}

func TestUploadLimiterBoundsManyKeys(t *testing.T) {
	t.Parallel()
	limiter, _ := testUploadLimiter(uploadLimiterCapacity, 30)
	accepted := 0
	for i := range 100000 {
		if limiter.Allow("user-" + strconv.Itoa(i)) {
			accepted++
		}
	}
	if accepted != uploadLimiterCapacity || len(limiter.items) != uploadLimiterCapacity {
		t.Error("distinct keys exceeded limiter capacity", accepted, len(limiter.items))
	}
	checkLimiterState(t, limiter)
}

func TestUploadLimiterKeyBounds(t *testing.T) {
	t.Parallel()
	limiter, _ := testUploadLimiter(2, 1)
	key := strings.Repeat("u", uploadLimiterKeyBytes)
	if !limiter.Allow(key) || limiter.Allow(key+"u") || !limiter.Allow("") {
		t.Error("key length boundary or empty-key compatibility changed")
	}
	padded := strings.Repeat(" ", 64<<10) + "user"
	if !limiter.Allow(strings.TrimSpace(padded)) || len(limiter.items) != 2 {
		t.Error("trimmed actor ID was not accepted")
	}
	checkLimiterState(t, limiter)
}

func TestUploadLimiterConcurrentCounter(t *testing.T) {
	t.Parallel()
	limiter, now := testUploadLimiter(2, 30)
	for range 2 {
		var accepted atomic.Int32
		var group sync.WaitGroup
		start := make(chan struct{})
		for range 256 {
			group.Go(func() {
				<-start
				if limiter.Allow("user") {
					accepted.Add(1)
				}
			})
		}
		close(start)
		group.Wait()
		if accepted.Load() != 30 {
			t.Error("concurrent requests bypassed the counter", accepted.Load())
		}
		*now = now.Add(time.Minute)
	}
	checkLimiterState(t, limiter)
}

func TestUploadLimiterConcurrentCapacity(t *testing.T) {
	t.Parallel()
	limiter, _ := testUploadLimiter(uploadLimiterCapacity, 30)
	var accepted atomic.Int32
	var group sync.WaitGroup
	for worker := range 8 {
		group.Go(func() {
			for i := worker; i < 100000; i += 8 {
				if limiter.Allow("user-" + strconv.Itoa(i)) {
					accepted.Add(1)
				}
			}
		})
	}
	group.Wait()
	if accepted.Load() != uploadLimiterCapacity {
		t.Error("concurrent distinct keys exceeded capacity", accepted.Load())
	}
	checkLimiterState(t, limiter)
}

func TestUploadLimiterSaturationReturns429(t *testing.T) {
	t.Parallel()
	for _, key := range []string{"new-user", "known-user", strings.Repeat("x", uploadLimiterKeyBytes+1)} {
		limiter, _ := testUploadLimiter(1, 1)
		limiter.Allow("known-user")
		handler := &Handler{
			limiter:       limiter,
			serviceTokens: map[string]string{serviceGateway: "fixture"},
		}
		route := handler.internalAuth(handler.gatewayOnly(http.HandlerFunc(handler.createUpload)))
		request := httptest.NewRequest(http.MethodPost, "/v1/uploads", strings.NewReader("invalid body"))
		request.Header.Set(userIDHeader, key)
		request.Header.Set(serviceTokenHeader, "fixture")
		response := httptest.NewRecorder()
		route.ServeHTTP(response, request)
		var result apperror.Error
		if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if response.Code != http.StatusTooManyRequests || result.Code != apperror.PermissionDenied || strings.Contains(response.Body.String(), key) {
			t.Error("saturated limiter changed its HTTP error or disclosed a key", response.Code)
		}
		checkLimiterState(t, limiter)
	}
}
