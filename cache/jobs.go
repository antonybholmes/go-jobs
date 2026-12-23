package cache

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/jellydator/ttlcache/v3"

	"github.com/antonybholmes/go-jobs/db"
	sysdb "github.com/antonybholmes/go-sys/db"
)

type (
	JobsStore interface {
		Get(ctx context.Context,
			userID uuid.UUID,
			jobTypes []string,

			maxAgeDays int,
			page *sysdb.RecordPage) (*db.JobSearchResult, bool, error)

		Set(ctx context.Context,
			userID uuid.UUID,
			jobTypes []string,

			maxAgeDays int,
			page *sysdb.RecordPage,
			result *db.JobSearchResult) error

		Delete(ctx context.Context,
			userID uuid.UUID,
			jobTypes []string,
			maxAgeDays int,
			page *sysdb.RecordPage) error

		DeleteByUserID(ctx context.Context,
			userID uuid.UUID) error
	}
)

const (
	CacheTTL      = 1 * time.Minute
	CacheCapacity = 1000
)

var (
	once     sync.Once
	instance *ttlcache.Cache[string, *db.JobSearchResult]
)

// Instance lazily initializes the cache once, thread-safely
func Instance() *ttlcache.Cache[string, *db.JobSearchResult] {
	once.Do(func() {
		instance = ttlcache.New(
			ttlcache.WithTTL[string, *db.JobSearchResult](CacheTTL),
			ttlcache.WithCapacity[string, *db.JobSearchResult](CacheCapacity),
			//ttlcache.WithDisableTouchOnHit[uuid.UUID, *db.JobSearchResult](),
		)
		go instance.Start()
	})
	return instance
}

// SetJobs adds or updates the given user's jobs in the cache with the default TTL.
func Set(ctx context.Context, userID uuid.UUID,
	jobTypes []string,
	maxAgeDays int,
	page *sysdb.RecordPage,
	result *db.JobSearchResult) {
	Instance().Set(MakeKey(userID, jobTypes, maxAgeDays, page), result, ttlcache.DefaultTTL)
}

// GetJobs retrieves the jobs for the given user ID and page from the cache.
// Returns the jobs and true if found, nil and false otherwise.
func Get(ctx context.Context, userID uuid.UUID,
	jobTypes []string,

	maxAgeDays int,
	page *sysdb.RecordPage) (*db.JobSearchResult, bool) {
	item := Instance().Get(MakeKey(userID, jobTypes, maxAgeDays, page))

	if item == nil {
		return nil, false
	}

	return item.Value(), true
}

func Delete(ctx context.Context, userID uuid.UUID,
	jobTypes []string,

	maxAgeDays int,
	page *sysdb.RecordPage) {
	Instance().Delete(MakeKey(userID, jobTypes, maxAgeDays, page))
}

// DeleteByUserID removes all cache entries for the given user ID.
func DeleteByUserID(ctx context.Context, userID uuid.UUID) {
	for _, key := range Instance().Keys() {
		if strings.HasPrefix(key, userID.String()) {
			Instance().Delete(key)
		}
	}
}

func MakeKey(userID uuid.UUID,
	jobTypes []string,

	maxAgeDays int,
	page *sysdb.RecordPage) string {

	// Construct the key using userID, jobTypes, includeExpired, maxAgeDays, and page
	key := userID.String() + ":" + strings.Join(jobTypes, ",") + ":" + fmt.Sprintf("%d", maxAgeDays) + ":" + page.String()
	return key
}
