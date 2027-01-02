package db

import (
	"context"
	"fmt"
	"uuid"

	awsjobs "github.com/antonybholmes/go-jobs/aws"
	"github.com/antonybholmes/go-sys/env"
	files "github.com/antonybholmes/go-users/files"
	"github.com/antonybholmes/go-web"
)

type (
	WebJobDBStore struct {
		JobDBStore
		CloudFrontJobStore *awsjobs.CloudFrontJobStore
	}
)

func NewWebJobDBStore(
	s3db *files.UserS3DBStore,
	cloudFrontJobStore *awsjobs.CloudFrontJobStore) *WebJobDBStore {
	return &WebJobDBStore{
		UserS3DB:           s3db,
		CloudFrontJobStore: cloudFrontJobStore,
	}
}

func (s *WebJobDBStore) JobFileOneHourPresignedUrl(ctx context.Context,
	userID uuid.UUID,
	jobFileID uuid.UUID) (*web.SignedURL, error) {

	jobFile, err := s.JobDBStore.FindJobFileByID(ctx, userID, jobFileID)
	if err != nil {
		return nil, fmt.Errorf("generate presigned URL: %w", err)
	}

	env.Debug().Msgf("generating presigned URL for job file %s, S3 object %s", jobFileID, jobFile.File.S3Object.Key)

	signedURL, err := s.CloudFrontJobStore.OneHourPresignedUrl(jobFile)
	if err != nil {
		return nil, fmt.Errorf("generate presigned URL: %w", err)
	}

	return signedURL, nil
}
