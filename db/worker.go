package db

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/antonybholmes/go-jobs"
	"github.com/jackc/pgx/v5"
)

type (
	PostgresWorkerStore struct {
		Store *PostgresJobStore
	}
)

func NewPostgresWorkerStore(postgresStore *PostgresJobStore) *PostgresWorkerStore {
	return &PostgresWorkerStore{
		Store: postgresStore,
	}
}

// UpdateJobStatus updates the job status and inserts any associated job files.
// When using job pointers, the job id should remain the same since this is
// the identifier used to update the existing job record.
func (s *PostgresWorkerStore) UpdateJobStatus(ctx context.Context, job *jobs.Job) error {

	tx, err := s.Store.UserS3DB.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx,
		UpdateJobStatusSql,
		pgx.NamedArgs{
			"id":        job.ID,
			"status_id": JobStatusMap[job.Status],
		})

	if err != nil {
		return fmt.Errorf("update job status: %w", err)
	}

	// if output job, insert the output files into the database
	if err := s.Store.InsertJobFiles(ctx, tx, job); err != nil {
		return fmt.Errorf("insert job files: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	return nil
}
