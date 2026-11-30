package db

import (
	"context"
	"fmt"

	awsjobs "github.com/antonybholmes/go-jobs/aws"
	awssys "github.com/antonybholmes/go-sys/aws"
)

type (
	PostgresWebStore struct {
		store              *PostgresStore
		cloudFrontJobStore *awsjobs.CloudFrontJobStore
	}
)

func NewPostgresWebStore(store *PostgresStore, cloudFrontJobStore *awsjobs.CloudFrontJobStore) *PostgresWebStore {
	return &PostgresWebStore{
		store:              store,
		cloudFrontJobStore: cloudFrontJobStore,
	}
}

func (s *PostgresWebStore) JobFileOneHourPresignedUrl(ctx context.Context,
	userID string,
	jobFileID string) (*awssys.SignedURL, error) {

	file, err := s.store.FindJobFileById(ctx, userID, jobFileID)
	if err != nil {
		return nil, fmt.Errorf("generate presigned URL: %w", err)
	}

	signedURL, err := s.cloudFrontJobStore.JobFileOneHourPresignedUrl(file)
	if err != nil {
		return nil, fmt.Errorf("generate presigned URL: %w", err)
	}

	return signedURL, nil
}
