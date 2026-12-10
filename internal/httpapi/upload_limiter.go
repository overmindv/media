package httpapi

import (
	"container/list"
	"strings"
	"sync"
	"time"
)

const (
	uploadLimiterCapacity     = 10000
	uploadLimiterCleanupBatch = 64
	uploadLimiterKeyBytes     = 128
)

type uploadWindow struct {
	key     string
	started time.Time
	count   int
}

type uploadLimiter struct {
	mutex    sync.Mutex
	items    map[string]*list.Element
	windows  list.List
	limit    int
	window   time.Duration
	capacity int
	now      func() time.Time
}

func newUploadLimiter(limit int, window time.Duration) *uploadLimiter {
	return &uploadLimiter{
		items:    make(map[string]*list.Element),
		limit:    limit,
		window:   window,
		capacity: uploadLimiterCapacity,
		now:      time.Now,
	}
}

// Allow ограничивает запросы одного пользователя в рамках этого процесса.
func (l *uploadLimiter) Allow(key string) bool {
	if key == "" {
		return true
	}
	if len(key) > uploadLimiterKeyBytes {
		return false
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	now := l.now()
	if element := l.items[key]; element != nil {
		item := element.Value.(*uploadWindow)
		if now.Sub(item.started) < l.window {
			if item.count >= l.limit {
				return false
			}
			item.count++

			return true
		}
		item.started, item.count = now, 1
		l.windows.MoveToBack(element)
		l.discardExpired(now)

		return true
	}
	l.discardExpired(now)
	if len(l.items) >= l.capacity {
		return false
	}
	// TrimSpace в actorFromRequest может оставить ссылку на весь буфер заголовка.
	stored := strings.Clone(key)
	item := &uploadWindow{
		key:     stored,
		started: now,
		count:   1,
	}
	l.items[stored] = l.windows.PushBack(item)

	return true
}

func (l *uploadLimiter) discardExpired(now time.Time) {
	// Окна одинаковой длины; новое или обновленное окно уходит в конец очереди.
	for range uploadLimiterCleanupBatch {
		first := l.windows.Front()
		if first == nil {
			return
		}
		item := first.Value.(*uploadWindow)
		if now.Sub(item.started) < l.window {
			return
		}
		delete(l.items, item.key)
		l.windows.Remove(first)
	}
}
