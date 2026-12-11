package db

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/antonybholmes/go-jobs"
	awsjobs "github.com/antonybholmes/go-jobs/aws"
	"github.com/antonybholmes/go-sys/log"
	"github.com/antonybholmes/go-users"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type (
	PostgresRunStore struct {
		Store        *PostgresJobStore
		WorkerQueues map[jobs.JobType]*awsjobs.SQSJobQueue
		//EmailQueue  jobs.MailQueue
	}
)

const (
	// We only run jobs with real users, so use an inner join to exclude jobs without a user.
	// Jobs without users are anonymous and designed for short tasks which do not need to be run in the background.
	ListOutboxJobsSql = `SELECT 
			j.id, 
			u.id as user_id, 
			u.email,
			u.name as user_name,
			j.name as job_name, 
			jt.name as type, 
			js.name as status,
			j.created_at,
			j.updated_at
		FROM jobs.jobs j
		JOIN users u ON j.user_id = u.id
		JOIN jobs.outbox o ON j.id = o.job_id
		JOIN jobs.statuses js ON j.status_id = js.id
		JOIN jobs.types jt ON j.type_id = jt.id
		WHERE o.published_at IS NULL
		ORDER BY o.created_at DESC
		LIMIT @limit`

	DeleteOutboxJobSql = `DELETE FROM jobs.outbox WHERE job_id = @job_id::uuid`

	UpdateOutboxJobSql = `UPDATE jobs.outbox SET published_at = now(), updated_at = now() WHERE job_id = @job_id::uuid`
)

func NewPostgresRunStore(postgresStore *PostgresJobStore, workerQueues map[jobs.JobType]*awsjobs.SQSJobQueue) *PostgresRunStore {
	return &PostgresRunStore{
		Store:        postgresStore,
		WorkerQueues: workerQueues,
		//EmailQueue:  emailQueue,
	}
}

func (s *PostgresRunStore) Pool() *pgxpool.Pool {
	return s.Store.Pool()
}

// UpdateJobStatus updates the job status and inserts any associated job files.
// When using job pointers, the job id should remain the same since this is
// the identifier used to update the existing job record.
func (s *PostgresRunStore) UpdateJobStatus(ctx context.Context, job *jobs.Job) error {

	tx, err := s.Pool().Begin(ctx)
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

// FlushJobs processes jobs from the outbox, sends them to the job queue, and deletes them from the outbox.
func (s *PostgresRunStore) FlushJobs(ctx context.Context) error {
	tx, err := s.Pool().Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin outbox transaction: %w", err)
	}
	defer tx.Rollback(context.Background())

	jobList := make([]*jobs.Job, 0)

	rows, err := s.Pool().Query(ctx,
		ListOutboxJobsSql,
		pgx.NamedArgs{
			"limit": 100,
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

	if err := s.Store.addJobFilesToJobs(ctx, tx, jobList); err != nil {
		return fmt.Errorf("add job files to jobs: %w", err)
	}

	for _, job := range jobList {
		log.Debug().Msgf("dispatching %v", job.ID)

		workerQueue, ok := s.WorkerQueues[job.Type]
		if !ok {
			return fmt.Errorf("worker queue for test not found")
		}

		if err := workerQueue.SendJob(ctx, job); err != nil {
			log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to send job to queue")
			return err
		}

		// job has been sent to the queue, now delete it from the outbox
		// if _, err := tx.Exec(ctx,
		// 	DeleteOutboxJobSql,
		// 	pgx.NamedArgs{
		// 		"job_id": job.ID,
		// 	}); err != nil {
		// 	return fmt.Errorf("mark job %s published: %w", job.ID, err)
		// }

		// We can update the outbox entry to mark it as published
		if _, err := tx.Exec(ctx,
			UpdateOutboxJobSql,
			pgx.NamedArgs{
				"job_id": job.ID,
			}); err != nil {
			return fmt.Errorf("mark job %s published: %w", job.ID, err)
		}

		// Update the job status in the database to reflect that it has been dispatched
		if _, err := tx.Exec(ctx,
			UpdateJobStatusSql,
			pgx.NamedArgs{
				"id":        job.ID,
				"status_id": JobStatusMap[jobs.JobStatusDispatched],
			}); err != nil {
			return fmt.Errorf("update job status to dispatched for job %s: %w", job.ID, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit published jobs: %w", err)
	}

	return nil
}
