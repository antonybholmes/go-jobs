package aws

import (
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
func (s *CloudFrontJobStore) JobFileOneHourPresignedUrl(file *jobs.JobFile) (*web.SignedURL, error) {
	return s.cloudfrontStore.OneHourPresignedURL(file.ObjectKey)
}
