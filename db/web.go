package db

import (
	"context"
	"fmt"

	"github.com/antonybholmes/go-jobs"
	awsjobs "github.com/antonybholmes/go-jobs/aws"
	awssys "github.com/antonybholmes/go-sys/aws"
	sysdb "github.com/antonybholmes/go-sys/db"
)

type (
	PostgresWebStore struct {
		Store              *PostgresStore
		CloudFrontJobStore *awsjobs.CloudFrontJobStore
	}

	WebStore interface {
		JobFileOneHourPresignedUrl(ctx context.Context, userID string, jobFileID string) (*awssys.SignedURL, error)
		ListJobs(ctx context.Context, userID string, jobTypes []string, page *sysdb.RecordPage) ([]*jobs.Job, error)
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
	jobFileID string) (*awssys.SignedURL, error) {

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

func (s *PostgresWebStore) ListJobs(ctx context.Context, userID string, jobTypes []string,
	page *sysdb.RecordPage) ([]*jobs.Job, error) {
	jobs, err := s.Store.ListJobs(ctx, userID, jobTypes, page)

	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}

	// sanitize job files
	for _, job := range jobs {
		job.Sanitize()
	}

	return jobs, nil
}
