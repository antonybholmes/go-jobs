package handlers

import (
	"context"

	"github.com/antonybholmes/go-jobs"
)

type (
	JobFunc func(ctx context.Context,
		job *jobs.Job,
		inputFiles []*jobs.JobFile,
		workDir string,
		inputPaths []string) ([]string, error)

	JobProcessor interface {
		ProcessFile(ctx context.Context, job *jobs.Job, handler JobFunc) error
	}
)
