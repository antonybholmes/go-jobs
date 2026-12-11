package aws

import (
	"fmt"

	"github.com/antonybholmes/go-jobs"
	"github.com/antonybholmes/go-web"
	awssys "github.com/antonybholmes/go-web/aws"
)

type (
	// CloudFrontJobStore provides signed URLs for job files stored in CloudFront.
	CloudFrontJobStore struct {
		cloudfrontStore *awssys.CloudFrontStore
	}
)

func NewCloudFrontJobStore(cloudfrontStore *awssys.CloudFrontStore) *CloudFrontJobStore {
	return &CloudFrontJobStore{
		cloudfrontStore: cloudfrontStore,
	}
}

// Generate a presigned url for a job file valid for 1 hour
func (s *CloudFrontJobStore) OneHourPresignedUrl(jobFile *jobs.JobFile) (*web.SignedURL, error) {
	if err := CheckJobFileS3Object(jobFile); err != nil {
		return nil, fmt.Errorf("no S3 object associated with job file: %w", err)
	}

	return s.cloudfrontStore.OneHourPresignedURL(jobFile.File.S3Object.Key)
}
