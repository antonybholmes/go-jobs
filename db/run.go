package db

import (
	"context"
	"fmt"

	"github.com/antonybholmes/go-jobs"
	awsjobs "github.com/antonybholmes/go-jobs/aws"
	sysdb "github.com/antonybholmes/go-sys/db"
	"github.com/antonybholmes/go-sys/env"
	"github.com/antonybholmes/go-users"
	files "github.com/antonybholmes/go-users/files"
	"github.com/jackc/pgx/v5"
)

type (
	RunJobDBStore struct {
		JobDBStore
		WorkerQueues map[jobs.JobType]*awsjobs.SQSJobQueue
	}
)

const (
	ListOutboxJobsSql = `SELECT 
			j.id, 
			u.id as user_id, 
			u.email,
			u.name as user_name,
			j.name as job_name, 
			j.type, 
			j.status,
			j.created_at,
			j.updated_at
		FROM jobs.jobs j
		JOIN users u ON j.user_id = u.id
		JOIN jobs.outbox o ON j.id = o.job_id
		WHERE o.published_at IS NULL
		ORDER BY o.created_at DESC
		LIMIT @limit`
)

func NewRunJobDBStore(
	s3db *files.UserS3DBStore,
	workerQueues map[jobs.JobType]*awsjobs.SQSJobQueue) *RunJobDBStore {
	return &RunJobDBStore{
		UserS3DB:     s3db,
		WorkerQueues: workerQueues,
	}
}

func (s *RunJobDBStore) FlushJobs(ctx context.Context) error {
	jobList := make([]*jobs.Job, 0)

	txRun := sysdb.NewTxRun(s.JobDBStore.UserS3DB.UserFileDB.Pool)

	if err := txRun.Run(ctx, func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			ListOutboxJobsSql,
			pgx.NamedArgs{
				"limit": sysdb.MaxPageSize,
			})
		if err != nil {
			return fmt.Errorf("query outbox jobs: %w", err)
		}

		defer rows.Close()

		for rows.Next() {
			var jobUser users.User
			var job jobs.Job

			if err := rows.Scan(&job.ID,
				&jobUser.ID,
				&jobUser.Email,
				&jobUser.Name,
				&job.Name,
				&job.Type,
				&job.Status,
				&job.CreatedAt,
				&job.UpdatedAt); err != nil {
				return fmt.Errorf("scan job: %w", err)
			}

			job.User = &jobUser

			// Job is being dispatched, update its status accordingly
			job.Status = jobs.JobStatusDispatched

			jobList = append(jobList, &job)
		}

		if err := s.JobDBStore.AddJobFilesToJobsTx(ctx, tx, jobList); err != nil {
			return fmt.Errorf("add job files to jobs: %w", err)
		}

		for _, job := range jobList {
			env.Debug().Msgf("dispatching %v", job.ID)

			workerQueue, ok := s.WorkerQueues[job.Type]
			if !ok {
				return fmt.Errorf("worker queue for test not found")
			}

			if err := workerQueue.SendJob(ctx, job); err != nil {
				env.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to send job to queue")
				return err
			}

			// Update the job status in the database to reflect that it has been dispatched
			if _, err := tx.Exec(ctx,
				UpdateJobStatusSql,
				pgx.NamedArgs{
					"id":            job.ID,
					"status":        jobs.JobStatusDispatched,
					"error_message": "",
				}); err != nil {
				return fmt.Errorf("update job status to dispatched for job %s: %w", job.ID, err)
			}

			// We can update the outbox entry to mark it as published
			if _, err := tx.Exec(ctx,
				UpdateOutboxJobSql,
				pgx.NamedArgs{
					"job_id": job.ID,
				}); err != nil {
				return fmt.Errorf("mark job %s published: %w", job.ID, err)
			}
		}

		return nil
	}); err != nil {
		return fmt.Errorf("run transaction: %w", err)
	}

	return nil
}
