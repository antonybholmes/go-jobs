package db

import (
	"context"
	"fmt"
	"uuid"

	"github.com/antonybholmes/go-jobs"
	awsjobs "github.com/antonybholmes/go-jobs/aws"

	sysdb "github.com/antonybholmes/go-sys/db"
	"github.com/antonybholmes/go-sys/log"
	"github.com/antonybholmes/go-web"
)

type (
	PostgresWebStore struct {
		Store              *PostgresJobStore
		CloudFrontJobStore *awsjobs.CloudFrontJobStore
	}

	WebStore interface {
		JobFileOneHourPresignedUrl(ctx context.Context, userID uuid.UUID, jobFileID uuid.UUID) (*web.SignedURL, error)
		SearchJobs(ctx context.Context, userID uuid.UUID, jobTypes []string, page *sysdb.RecordPage) ([]*jobs.Job, error)
		SearchAllJobs(ctx context.Context, jobTypes []string, page *sysdb.RecordPage) ([]*jobs.Job, error)
		UserDeleteJob(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) error
		UserDeleteJobs(ctx context.Context, userID uuid.UUID, jobIDs []uuid.UUID) error
	}
)

func NewPostgresWebStore(store *PostgresJobStore, cloudFrontJobStore *awsjobs.CloudFrontJobStore) *PostgresWebStore {
	return &PostgresWebStore{
		Store:              store,
		CloudFrontJobStore: cloudFrontJobStore,
	}
}

func (s *PostgresWebStore) JobFileOneHourPresignedUrl(ctx context.Context,
	userID uuid.UUID,
	jobFileID uuid.UUID) (*web.SignedURL, error) {

	jobFile, err := s.Store.FindJobFileById(ctx, userID, jobFileID)
	if err != nil {
		return nil, fmt.Errorf("generate presigned URL: %w", err)
	}

	log.Debug().Msgf("generating presigned URL for job file %s, S3 object %s", jobFileID, jobFile.File.S3Object.Key)

	signedURL, err := s.CloudFrontJobStore.OneHourPresignedUrl(jobFile)
	if err != nil {
		return nil, fmt.Errorf("generate presigned URL: %w", err)
	}

	return signedURL, nil
}

func (s *PostgresWebStore) SearchJobs(ctx context.Context, userID uuid.UUID, jobTypes []string,
	page *sysdb.RecordPage) (*JobSearchResult, error) {
	results, err := s.Store.SearchJobs(ctx, userID, jobTypes, page)

	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}

	return results, nil
}

func (s *PostgresWebStore) AdminSearchJobs(ctx context.Context, jobTypes []string,
	page *sysdb.RecordPage) (*JobSearchResult, error) {
	results, err := s.Store.AdminSearchJobs(ctx, jobTypes, page)

	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}

	return results, nil
}

func (s *PostgresWebStore) UserDeleteJob(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) error {
	return s.Store.UserDeleteJob(ctx, userID, jobID)
}

func (s *PostgresWebStore) UserDeleteJobs(ctx context.Context, userID uuid.UUID, jobIDs []uuid.UUID) error {
	return s.Store.UserDeleteJobs(ctx, userID, jobIDs)
}
