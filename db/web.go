package db

import (
	"context"
	"fmt"

	awsjobs "github.com/antonybholmes/go-jobs/aws"
	awssys "github.com/antonybholmes/go-sys/aws"
)

type (
	PostgresWebStore struct {
		Store              *PostgresStore
		CloudFrontJobStore *awsjobs.CloudFrontJobStore
	}

	WebStore interface {
		JobFileOneHourPresignedUrl(ctx context.Context, userID string, jobFileID string) (*awssys.SignedURL, error)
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
