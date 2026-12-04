package db

import (
	"context"
	"fmt"

	"github.com/antonybholmes/go-jobs"
	awsjobs "github.com/antonybholmes/go-jobs/aws"

	sysdb "github.com/antonybholmes/go-sys/db"
	"github.com/antonybholmes/go-web"
)

type (
	PostgresWebStore struct {
		Store              *PostgresStore
		CloudFrontJobStore *awsjobs.CloudFrontJobStore
	}

	WebStore interface {
		JobFileOneHourPresignedUrl(ctx context.Context, userID string, jobFileID string) (*web.SignedURL, error)
		SearchJobs(ctx context.Context, userID string, jobTypes []string, page *sysdb.RecordPage) ([]*jobs.Job, error)
		SearchAllJobs(ctx context.Context, jobTypes []string, page *sysdb.RecordPage) ([]*jobs.Job, error)
	}
)

func NewPostgresWebStore(store *PostgresStore, cloudFrontJobStore *awsjobs.CloudFrontJobStore) *PostgresWebStore {
	return &PostgresWebStore{
		Store:              store,
		CloudFrontJobStore: cloudFrontJobStore,
	}
}

func (s *PostgresWebStore) JobFileOneHourPresignedUrl(ctx context.Context,
	userID string,
	jobFileID string) (*web.SignedURL, error) {

	file, err := s.Store.FindJobFileById(ctx, userID, jobFileID)
	if err != nil {
		return nil, fmt.Errorf("generate presigned URL: %w", err)
	}

	signedURL, err := s.CloudFrontJobStore.JobFileOneHourPresignedUrl(file)
	if err != nil {
		return nil, fmt.Errorf("generate presigned URL: %w", err)
	}

	return signedURL, nil
}

func (s *PostgresWebStore) SearchJobs(ctx context.Context, userID string, jobTypes []string,
	page *sysdb.RecordPage) (*JobSearchResult, error) {
	results, err := s.Store.SearchJobs(ctx, userID, jobTypes, page)

	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}

	// sanitize job files
	for _, job := range results.Jobs {
		job.Sanitize()
	}

	return results, nil
}

func (s *PostgresWebStore) SearchAllJobs(ctx context.Context, jobTypes []string,
	page *sysdb.RecordPage) (*JobSearchResult, error) {
	results, err := s.Store.SearchAllJobs(ctx, jobTypes, page)

	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}

	// sanitize job files
	for _, job := range results.Jobs {
		job.Sanitize()
	}

	return results, nil
}
