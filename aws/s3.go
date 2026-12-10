package aws

import (
	"context"
	"fmt"
	"io"
	"path"
	"uuid"

	"github.com/antonybholmes/go-jobs"
	sysfiles "github.com/antonybholmes/go-sys/files"
	"github.com/antonybholmes/go-sys/log"
	awsusers "github.com/antonybholmes/go-users/aws"
)

type (
	S3JobStore struct {
		S3ObjectStore *awsusers.S3ObjectStore
	}
)

func NewS3JobStore(s3ObjectStore *awsusers.S3ObjectStore) *S3JobStore {
	return &S3JobStore{
		S3ObjectStore: s3ObjectStore,
	}
}

func (s *S3JobStore) UploadJobFiles(ctx context.Context, job *jobs.Job) error {

	if len(job.Files) == 0 {
		return fmt.Errorf("no files associated with job")
	}

	for _, file := range job.Files {
		if file.S3Object == nil {
			return fmt.Errorf("no S3 object associated with job file")
		}

		log.Debug().Msgf("uploading file %s to S3 bucket %s", file.S3Object.Key, s.S3ObjectStore.S3Store.Bucket())
		if err := s.UploadFile(ctx, file); err != nil {
			return fmt.Errorf("upload file %s to S3: %w", file.S3Object.Key, err)
		}
	}

	return nil
}

func (s *S3JobStore) UploadFiles(ctx context.Context, files []*jobs.JobFile) error {

	if len(files) == 0 {
		return fmt.Errorf("no files associated with job")
	}

	for _, file := range files {
		if err := s.UploadFile(ctx, file); err != nil {
			return fmt.Errorf("upload file %s to S3: %w", file.S3Object.Key, err)
		}
	}

	return nil
}

func (s *S3JobStore) UploadFile(ctx context.Context, jobFile *jobs.JobFile) error {

	if jobFile == nil {
		return fmt.Errorf("no file provided")
	}

	if jobFile.S3Object == nil {
		return fmt.Errorf("no S3 object associated with job file")
	}

	if jobFile.S3Object.Key == "" {
		return fmt.Errorf("file key is empty")
	}

	if jobFile.S3Object.File.Content == nil {
		return fmt.Errorf("file content is empty")
	}

	if err := s.S3ObjectStore.UploadObject(ctx, jobFile.S3Object); err != nil {
		return fmt.Errorf("upload file %s to S3: %w", jobFile.S3Object.Key, err)
	}

	return nil
}

// ObjectReader returns an io.ReadCloser for reading the contents of a job file from S3. The caller is responsible for closing the reader.
func (s *S3JobStore) ObjectReader(ctx context.Context, file *jobs.JobFile) (io.ReadCloser, error) {
	return s.S3ObjectStore.ObjectReader(ctx, file.S3Object.Key)
}

func (s *S3JobStore) DownloadFile(ctx context.Context,
	file *jobs.JobFile,
	filepath string) (string, error) {

	return s.S3ObjectStore.DownloadFile(ctx, file.S3Object.Key, filepath)
}

func MakeS3InputKey(job *jobs.Job, filename string) string {
	return path.Join(MakeS3JobKey(job), "inputs", filename)
}

func MakeS3JobFileInputKey(job *jobs.Job, file *jobs.JobFile) string {
	return path.Join(MakeS3JobKey(job), "inputs", file.S3Object.File.Name)
}

func MakeS3RandInputKey(job *jobs.Job, filename string) string {
	id := uuid.NewV7()
	//id := sys.NanoId()

	// Use approved file extension for the uploaded file
	ext := sysfiles.FileExtOr(filename, "txt")

	return path.Join(MakeS3JobKey(job), "inputs", id.String()+"."+ext)
}

// MakeS3JobFileOutputKey generates the S3 key for storing output files of a job.

func MakeS3OutputKey(job *jobs.Job, file string) string {
	return path.Join(MakeS3JobKey(job), "outputs", file)
}

func MakeS3JobFileOutputKey(job *jobs.Job, file *jobs.JobFile) string {
	return MakeS3OutputKey(job, file.S3Object.File.Name)
}

// Files are given a unique identifier with a matching file extension.
func MakeS3JobFileRandOutputKey(job *jobs.Job, filename string) string {
	id := uuid.NewV7()

	// Use approved file extension for the uploaded file
	ext := sysfiles.FileExtOr(filename, "txt")
	return path.Join(MakeS3JobKey(job), "outputs", id.String()+"."+ext)
}

// The base key for a user's job in S3 storage. We store all files related to the job under this key.
func MakeS3JobKey(job *jobs.Job) string {
	return path.Join("users", job.User.ID.String(), string(job.Type), job.ID.String())
}
