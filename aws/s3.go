package aws

import (
	"context"
	"fmt"
	"io"
	"path"
	"uuid"

	"github.com/antonybholmes/go-jobs"
	sysfiles "github.com/antonybholmes/go-sys/files"
	awsweb "github.com/antonybholmes/go-web/aws"
)

type (
	S3JobStore struct {
		s3Store *awsweb.S3Store
		prefix  string
	}
)

func NewS3JobStore(s3Store *awsweb.S3Store, prefix string) *S3JobStore {
	return &S3JobStore{
		s3Store: s3Store,
		prefix:  prefix,
	}
}

func (s *S3JobStore) SetPrefix(prefix string) {
	s.prefix = prefix
}

func (s *S3JobStore) Prefix() string {
	return s.prefix
}

func (s *S3JobStore) Upload(ctx context.Context, job *jobs.Job) error {

	if len(job.Files) == 0 {
		return fmt.Errorf("no files associated with job")
	}

	for _, file := range job.Files {
		if err := s.UploadFile(ctx, file); err != nil {
			return fmt.Errorf("upload file %s to S3: %w", file.ObjectKey, err)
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
			return fmt.Errorf("upload file %s to S3: %w", file.ObjectKey, err)
		}
	}

	return nil
}

func (s *S3JobStore) UploadFile(ctx context.Context, file *jobs.JobFile) error {

	if file == nil {
		return fmt.Errorf("no file provided")
	}

	if file.ObjectKey == "" {
		return fmt.Errorf("file key is empty")
	}

	if file.Content == nil {
		return fmt.Errorf("file content is empty")
	}

	key := path.Join(s.prefix, file.ObjectKey)

	if err := s.s3Store.Upload(ctx, key, file.Content); err != nil {
		return fmt.Errorf("upload file %s to S3: %w", file.ObjectKey, err)
	}

	return nil
}

// ObjectReader returns an io.ReadCloser for reading the contents of a job file from S3. The caller is responsible for closing the reader.
func (s *S3JobStore) ObjectReader(ctx context.Context, file *jobs.JobFile) (io.ReadCloser, error) {
	key := path.Join(s.prefix, file.ObjectKey)
	return s.s3Store.ObjectReader(ctx, key)
}

func (s *S3JobStore) DownloadFile(ctx context.Context,
	file *jobs.JobFile,
	filepath string) (string, error) {

	key := path.Join(s.prefix, file.ObjectKey)

	if _, err := s.s3Store.DownloadFile(ctx, key, filepath); err != nil {
		return "", fmt.Errorf("download file %s from S3: %w", file.ObjectKey, err)
	}

	return filepath, nil
}

func MakeS3InputKey(job *jobs.Job, filename string) string {
	return path.Join(MakeS3JobKey(job), "inputs", filename)
}

func MakeS3JobFileInputKey(job *jobs.Job, file *jobs.JobFile) string {
	return path.Join(MakeS3JobKey(job), "inputs", file.Filename)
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
	return MakeS3OutputKey(job, file.Filename)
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
	return path.Join("users", job.User.ID, string(job.Type), job.ID)
}
