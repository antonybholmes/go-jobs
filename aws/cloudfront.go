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
func (s *CloudFrontJobStore) OneHourPresignedUrl(file *jobs.JobFile) (*web.SignedURL, error) {
	if file.S3Object == nil {
		return nil, fmt.Errorf("no S3 object associated with job file")
	}

	return s.cloudfrontStore.OneHourPresignedURL(file.S3Object.Key)
}
