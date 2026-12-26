package db

import (
	"context"
	"fmt"
	"uuid"

	awsjobs "github.com/antonybholmes/go-jobs/aws"

	"github.com/antonybholmes/go-sys/log"
	"github.com/antonybholmes/go-web"
)

type (
	PostgresWebStore struct {
		JobDBStore         *PostgresJobStore
		CloudFrontJobStore *awsjobs.CloudFrontJobStore
	}

	WebStore interface {
		JobFileOneHourPresignedUrl(ctx context.Context, userID uuid.UUID, jobFileID uuid.UUID) (*web.SignedURL, error)
		//SearchJobs(ctx context.Context, isAdmin bool, userIDs []uuid.UUID, jobTypes []string, maxAgeDays int, page *sysdb.RecordPage) ([]*jobs.Job, error)
		//SearchAllJobs(ctx context.Context, jobTypes []string, page *sysdb.RecordPage) ([]*jobs.Job, error)
		//UserDeleteJob(ctx context.Context, userID uuid.UUID, jobID uuid.UUID) error
		//UserDeleteJobs(ctx context.Context, userID uuid.UUID, jobIDs []uuid.UUID) error
	}
)

func NewPostgresWebStore(jobDBStore *PostgresJobStore, cloudFrontJobStore *awsjobs.CloudFrontJobStore) *PostgresWebStore {
	return &PostgresWebStore{
		JobDBStore:         jobDBStore,
		CloudFrontJobStore: cloudFrontJobStore,
	}
}

func (s *PostgresWebStore) JobFileOneHourPresignedUrl(ctx context.Context,
	userID uuid.UUID,
	jobFileID uuid.UUID) (*web.SignedURL, error) {

	jobFile, err := s.JobDBStore.FindJobFileById(ctx, userID, jobFileID)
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
