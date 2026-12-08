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
		Store              *PostgresJobStore
		CloudFrontJobStore *awsjobs.CloudFrontJobStore
	}

	WebStore interface {
		JobFileOneHourPresignedUrl(ctx context.Context, userID string, jobFileID string) (*web.SignedURL, error)
		SearchJobs(ctx context.Context, userID string, jobTypes []string, page *sysdb.RecordPage) ([]*jobs.Job, error)
		SearchAllJobs(ctx context.Context, jobTypes []string, page *sysdb.RecordPage) ([]*jobs.Job, error)
		UserDeleteJob(ctx context.Context, userID string, jobID string) error
		UserDeleteJobs(ctx context.Context, userID string, jobIDs []string) error
	}
)

func NewPostgresWebStore(store *PostgresJobStore, cloudFrontJobStore *awsjobs.CloudFrontJobStore) *PostgresWebStore {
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

	signedURL, err := s.CloudFrontJobStore.OneHourPresignedUrl(file)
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

func (s *PostgresWebStore) UserDeleteJob(ctx context.Context, userID string, jobID string) error {
	return s.Store.UserDeleteJob(ctx, userID, jobID)
}

func (s *PostgresWebStore) UserDeleteJobs(ctx context.Context, userID string, jobIDs []string) error {
	return s.Store.UserDeleteJobs(ctx, userID, jobIDs)
}
