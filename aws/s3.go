package aws

import (
	"context"
	"fmt"
	"io"
	"path"
	"uuid"

	"github.com/antonybholmes/go-jobs"
	sysfiles "github.com/antonybholmes/go-sys/files"
	userfiles "github.com/antonybholmes/go-users/files"
)

type (
	S3JobStore struct {
		S3ObjectStore *userfiles.UserFileS3ObjectStore
	}
)

func NewS3JobStore(s3ObjectStore *userfiles.UserFileS3ObjectStore) *S3JobStore {
	return &S3JobStore{
		S3ObjectStore: s3ObjectStore,
	}
}

func (s *S3JobStore) UploadJobFiles(ctx context.Context, job *jobs.Job) error {
	return s.UploadFiles(ctx, job.Files)
}

func (s *S3JobStore) UploadFiles(ctx context.Context, files []*jobs.JobFile) error {

	if len(files) == 0 {
		return fmt.Errorf("no files associated with job")
	}

	for _, file := range files {
		if err := s.UploadFile(ctx, file); err != nil {
			return fmt.Errorf("upload file %s to S3: %w", file.File.S3Object.Key, err)
		}
	}

	return nil
}

func (s *S3JobStore) UploadFile(ctx context.Context, jobFile *jobs.JobFile) error {
	if err := s.S3ObjectStore.UploadObject(ctx, jobFile.File); err != nil {
		return fmt.Errorf("upload file %s to S3: %w", jobFile.File.S3Object.Key, err)
	}

	return nil
}

// ObjectReader returns an io.ReadCloser for reading the contents of a job file from files.s3_ The caller is responsible for closing the reader.
func (s *S3JobStore) ObjectReader(ctx context.Context, jobFile *jobs.JobFile) (io.ReadCloser, error) {
	if err := CheckJobFileS3Object(jobFile); err != nil {
		return nil, err
	}

	return s.S3ObjectStore.ObjectReader(ctx, jobFile.File.S3Object.Key)
}

func (s *S3JobStore) DownloadFile(ctx context.Context,
	file *jobs.JobFile,
	filepath string) (string, error) {

	if err := CheckJobFileS3Object(file); err != nil {
		return "", err
	}

	return s.S3ObjectStore.DownloadFile(ctx, file.File.S3Object.Key, filepath)
}

func CheckJobFileS3Object(jobFile *jobs.JobFile) error {
	if jobFile == nil {
		return fmt.Errorf("no job file provided")
	}

	return userfiles.CheckFileS3Object(jobFile.File)
}

func MakeS3InputKey(job *jobs.Job, filename string) (string, error) {

	key, err := MakeS3JobKey(job)
	if err != nil {
		return "", err
	}

	return path.Join(key, "inputs", filename), nil
}

func MakeS3JobFileInputKey(job *jobs.Job, file *jobs.JobFile) (string, error) {
	key, err := MakeS3JobKey(job)
	if err != nil {
		return "", err
	}

	return path.Join(key, "inputs", file.File.Name), nil
}

func MakeS3RandInputKey(job *jobs.Job, filename string) (string, error) {
	id := uuid.NewV7()

	// Use approved file extension for the uploaded file
	ext := sysfiles.FileExtOr(filename, "txt")

	key, err := MakeS3JobKey(job)
	if err != nil {
		return "", err
	}

	return path.Join(key, "inputs", id.String()+"."+ext), nil
}

// MakeS3JobFileOutputKey generates the S3 key for storing output files of a job.
func MakeS3OutputKey(job *jobs.Job, file string) (string, error) {

	key, err := MakeS3JobKey(job)
	if err != nil {
		return "", err
	}

	return path.Join(key, "outputs", file), nil
}

func MakeS3JobFileOutputKey(job *jobs.Job, jobFile *jobs.JobFile) (string, error) {
	return MakeS3OutputKey(job, jobFile.File.Name)
}

// Files are given a unique identifier with a matching file extension.
func MakeS3JobFileRandOutputKey(job *jobs.Job, filename string) (string, error) {
	id := uuid.NewV7()

	// Use approved file extension for the uploaded file
	ext := sysfiles.FileExtOr(filename, "txt")

	key, err := MakeS3JobKey(job)
	if err != nil {
		return "", err
	}

	return path.Join(key, "outputs", id.String()+"."+ext), nil
}

// The base key for a user's job in S3 storage. We store all files related to the job under this key.
func MakeS3JobKey(job *jobs.Job) (string, error) {
	if job == nil {
		return "", fmt.Errorf("no job provided")
	}

	if job.User == nil {
		return "", fmt.Errorf("no user provided")
	}

	// get datePath as YYYY/MM/DD
	datePath := job.CreatedAt.Format("2006/01/02")

	return path.Join("users", job.User.ID.String(), string(job.Type), datePath, job.ID.String()), nil
}
