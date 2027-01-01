package db

import (
	"context"
	_ "embed"
	"fmt"
	"time"
	"uuid"

	"github.com/antonybholmes/go-jobs"
	awsjobs "github.com/antonybholmes/go-jobs/aws"
	sysdb "github.com/antonybholmes/go-sys/db"
	"github.com/antonybholmes/go-sys/env"
	"github.com/antonybholmes/go-users"
	"github.com/antonybholmes/go-web"

	"github.com/antonybholmes/go-users/client"
	files "github.com/antonybholmes/go-users/files"
	userfiles "github.com/antonybholmes/go-users/files"
	webforms "github.com/antonybholmes/go-web/forms"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type (
	TypeID int

	PostgresJobStore struct {
		WorkerQueues       map[jobs.JobType]*awsjobs.SQSJobQueue
		UserS3DB           *files.UserS3DBStore
		CloudFrontJobStore *awsjobs.CloudFrontJobStore
	}

	JobSearchResult struct {
		Stats *sysdb.RecordStats `json:"stats"`
		Jobs  []*jobs.Job        `json:"jobs"`
	}

	JobStore interface {
		InsertJob(ctx context.Context, job *jobs.Job) error
		UpdateJobStatus(ctx context.Context, jobID string, status jobs.JobStatus) error
		JobCompleted(ctx context.Context, jobID string) error
		JobError(ctx context.Context, jobID string) error
		//CountJobs(ctx context.Context, userID string, types []jobs.JobType, maxAgeDays int) (int, error)
		SearchJobs(ctx context.Context, isAdmin bool, userIDs []uuid.UUID, types []jobs.JobType, maxAgeDays int, page *sysdb.RecordPage) (*JobSearchResult, error)
		//AdminSearchJobs(ctx context.Context, types []jobs.JobType, maxAgeDays int, page *sysdb.RecordPage) (*JobSearchResult, error)
		UserDeleteJob(ctx context.Context, userID string, jobID string) error
		UserDeleteJobs(ctx context.Context, userID string, jobIDs []string) error
	}
)

const (
	MaxAgeDays = 30

	// If job already exists, update its status.
	InsertJobSql = `INSERT INTO jobs.jobs
		(id, user_id, name, type, status, client_ip, user_agent, created_at, updated_at)
		VALUES 
		(@id::uuid, @user_id::uuid, @name, @type, @status, @client_ip, @user_agent, @created_at, @updated_at)
		ON CONFLICT (id) 
		DO UPDATE SET
			status = EXCLUDED.status,
			updated_at = NOW()`

	// Soft delete a job for a specific user
	UserDeleteJobSql = `UPDATE jobs.jobs SET deleted_at = NOW()
		WHERE id = @id::uuid AND user_id = @user_id::uuid`

	UserDeleteJobsSql = `UPDATE jobs.jobs SET deleted_at = NOW()
		WHERE user_id = @user_id::uuid AND id = ANY(@ids::uuid[])`

	DeleteJobSql = `UPDATE jobs.jobs SET deleted_at = NOW()
		WHERE id = @id::uuid`

	DeleteJobsSql = `UPDATE jobs.jobs SET deleted_at = NOW()
		WHERE id = ANY(@ids::uuid[])`

	InsertOutboxJobSql = `INSERT INTO jobs.outbox
		(job_id)
		VALUES 
		(@job_id::uuid)
		ON CONFLICT (job_id) DO NOTHING`

	UpdateJobStatusSql = `UPDATE jobs.jobs SET 
			status = @status, 
			error_message = @error_message, 
			updated_at = NOW() 
		WHERE id = @id::uuid`

	// Update the status of a job that is in error state,
	// incrementing the retry count and resetting the error message.
	// Retries are allowed from error or completed states.
	RetryJobSql = `UPDATE jobs.jobs SET 
			status = 'submitted',
			retry_count = retry_count + 1,
			error_message = '',
			updated_at = NOW() 
		WHERE 
			(@is_admin::boolean OR user_id = @user_id::uuid) AND
			id = @id::uuid AND 
			(status = 'error' OR status = 'completed')`

	RetryJobOutboxSql = `UPDATE jobs.outbox SET 
			published_at = NULL,
			updated_at = NOW() 
		WHERE 
			job_id = @id::uuid AND 
			published_at IS NOT NULL`

	InsertJobFileSql = `INSERT INTO jobs.files 
		(job_id, role, file_id)
		VALUES 
		(@job_id::uuid, @role, @file_id::uuid)
		ON CONFLICT (job_id, role, file_id) DO UPDATE SET updated_at = NOW()`

	SelectJobUserInfoSql = `SELECT 
		user_id, 
		type
		FROM jobs.jobs
		WHERE jobs.id = @id::uuid`

	// Count all jobs for a specific user, excluding soft deleted jobs.
	// Count all jobs for all users, excluding soft deleted jobs.
	// CountUserJobsSql = `SELECT
	// 		COUNT(j.id)
	// 	FROM jobs.jobs j
	// 	WHERE
	// 		j.user_id = @user_id::uuid AND
	// 		j.deleted_at IS NULL AND
	// 		(@types::text[] IS NULL OR j.type = ANY(@types::text[]))`

	// CountAllJobsSql = `SELECT
	// 		COUNT(j.id)
	// 	FROM jobs.jobs j
	// 	WHERE
	// 		(@types::text[] IS NULL OR j.type = ANY(@types::text[]))`

	CountJobsSql = `SELECT 
			COUNT(j.id)
		FROM jobs.jobs j
		WHERE 
			(CARDINALITY(@user_ids::uuid[]) = 0 OR j.user_id = ANY(@user_ids::uuid[])) AND 
			(CARDINALITY(@types::text[]) = 0 OR j.type = ANY(@types::text[])) AND
			(@keep_deleted::boolean OR j.deleted_at IS NULL) AND
			-- no older than 30 days
			(@max_age_days < 0 OR j.created_at >= NOW() - (@max_age_days * INTERVAL '1 day'))`

	// Search jobs for a specific user with optional filters for job types and age.
	// This will exclude jobs that have been soft deleted.
	SearchJobsSql = `SELECT 
			u.id as user_id,
			u.email as user_email,
			u.name as user_name,
			j.id,
			j.name,
			j.type, 
			j.status,
			j.client_ip,
			j.user_agent,
			j.retry_count,
			j.error_message,
			j.created_at,
			j.updated_at
		FROM jobs.jobs j
		LEFT JOIN users u ON j.user_id = u.id
		WHERE 
			(CARDINALITY(@user_ids::uuid[]) = 0 OR j.user_id = ANY(@user_ids::uuid[])) AND 
			(CARDINALITY(@types::text[]) = 0 OR j.type = ANY(@types::text[])) AND
			(@keep_deleted::boolean OR j.deleted_at IS NULL) AND
			-- no older than 30 days
			(@max_age_days < 0 OR j.created_at >= NOW() - (@max_age_days * INTERVAL '1 day'))
		ORDER BY
			-- order by creation date and status e.g. submitted, dispatched, running, completed, failed
			j.created_at DESC,
			j.status DESC
		LIMIT @limit OFFSET @offset`

	// AdminSearchJobsSql = `SELECT
	// 		u.id as user_id,
	// 		u.email as user_email,
	// 		u.name as user_name,
	// 		j.id,
	// 		j.name,
	// 		j.type,
	// 		j.status,
	// 		j.client_ip::text,
	// 		j.user_agent,
	// 		j.error_message,
	// 		j.created_at,
	// 		j.updated_at
	// 	FROM jobs.jobs j
	// 	LEFT JOIN users u ON j.user_id = u.id
	// 	WHERE
	// 		(@types::text[] IS NULL OR j.type = ANY(@types::text[])) AND
	// 		-- no older than 30 days
	// 		(@max_age_days < 0 OR j.created_at >= NOW() - (@max_age_days * INTERVAL '1 day'))
	// 	ORDER BY
	// 		-- order by creation date and status e.g. submitted, dispatched, running, completed, failed
	// 		j.created_at DESC,
	// 		j.user_id DESC,
	// 		j.status DESC
	// 	LIMIT @limit OFFSET @offset`

	ListJobFilesSql = `SELECT
			jf.job_id AS job_id,
			jf.id AS job_file_id,
			jf.role AS job_file_role,
			jf.created_at AS job_file_created_at,
			jf.updated_at AS job_file_updated_at,
			f.id AS file_id,
			f.filename AS file_filename,
			f.content_type AS file_content_type,
			f.origin AS file_origin,
			f.size_bytes AS file_size_bytes,
			f.created_at AS file_created_at,
			f.updated_at AS file_updated_at,
			s3o.id AS s3_object_id,
			s3o.object_key AS s3_object_key,
			s3o.created_at AS s3_created_at,
			s3o.updated_at AS s3_updated_at
		FROM jobs.files AS jf
		JOIN files.files f ON jf.file_id = f.id
		LEFT JOIN files.s3_objects s3o ON f.id = s3o.file_id
		WHERE 
			jf.job_id = ANY(@ids::uuid[])`

	// Must be a valid job file ID and belong to the specified user.
	JobFileSql = `SELECT
			jf.job_id AS job_id,
			jf.id AS job_file_id,
			jf.role AS job_file_role,
			jf.created_at AS job_file_created_at,
			jf.updated_at AS job_file_updated_at,
			f.id AS file_id,
			f.filename AS file_filename,
			f.content_type AS file_content_type,
			f.size_bytes AS file_size_bytes,
			f.created_at AS file_created_at,
			f.updated_at AS file_updated_at,
			s3o.id AS s3_object_id,
			s3o.object_key AS s3_object_key,
			s3o.created_at AS s3_created_at,
			s3o.updated_at AS s3_updated_at
		FROM jobs.files AS jf
		JOIN files.files f ON jf.file_id = f.id
		JOIN files.s3_objects s3o ON f.id = s3o.file_id
		JOIN jobs.jobs j ON jf.job_id = j.id
		WHERE 
			jf.id = @id::uuid AND 
			j.user_id = @user_id::uuid`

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

	DeleteOutboxJobSql = `DELETE FROM jobs.outbox WHERE job_id = @job_id::uuid`

	UpdateOutboxJobSql = `UPDATE jobs.outbox SET published_at = now(), updated_at = now() WHERE job_id = @job_id::uuid`
)

func NewJobSearchResult(jobs []*jobs.Job, stats *sysdb.RecordStats) *JobSearchResult {
	return &JobSearchResult{
		Jobs:  jobs,
		Stats: stats,
	}
}

func NewPostgresStore(
	s3db *files.UserS3DBStore,
	cloudFrontJobStore *awsjobs.CloudFrontJobStore,
	workerQueues map[jobs.JobType]*awsjobs.SQSJobQueue) *PostgresJobStore {
	return &PostgresJobStore{
		WorkerQueues:       workerQueues,
		UserS3DB:           s3db,
		CloudFrontJobStore: cloudFrontJobStore,
	}
}

func (s *PostgresJobStore) Pool() *pgxpool.Pool {
	return s.UserS3DB.Pool()
}

// Updates the job status, inserting the job if it has not been submitted yet.
// If you update a job that has not been submitted yet, it will throw an error.
func (s *PostgresJobStore) UpdateJobStatus(ctx context.Context, job *jobs.Job) error {

	tx := sysdb.NewTxRun(s.Pool())

	if err := tx.Run(ctx, func(ctx context.Context, tx pgx.Tx) error {

		args := pgx.NamedArgs{
			"id":            job.ID,
			"status":        job.Status,
			"error_message": job.ErrorMessage,
		}

		var sql string

		// We need only basic job info
		sql = UpdateJobStatusSql

		if job.Status == jobs.JobStatusSubmitted {
			sql = InsertJobSql

			// Insertions need extra fields for new jobs
			args["name"] = job.Name
			args["type"] = job.Type
			args["client_ip"] = job.ClientInfo.ClientIP
			args["user_agent"] = job.ClientInfo.UserAgent
			args["created_at"] = job.CreatedAt
			args["updated_at"] = job.UpdatedAt
			args["user_id"] = nil

			// User ids are optional in jobs
			if job.User != nil {
				args["user_id"] = job.User.ID
			}
		}

		env.Debug().Msgf("Inserting job with args: %v", args["error_message"])

		// For idempotency, job will fail insert if we try to insert a duplicate job ID.
		_, err := tx.Exec(ctx,
			sql,
			args)

		if err != nil {
			env.Error().Err(err).Msg("Failed to insert job")
			return fmt.Errorf("insert job: %w", err)
		}

		env.Debug().Msgf("Inserting job files: %v", job.Files)

		// Insert job files associated with the job
		err = s.InsertJobFiles(ctx, tx, job)

		if err != nil {
			env.Error().Err(err).Msg("Failed to insert job files")
			return fmt.Errorf("update job file: %w", err)
		}

		// Insert the job into the outbox for processing
		_, err = tx.Exec(ctx, InsertOutboxJobSql,
			pgx.NamedArgs{
				"job_id": job.ID,
			})

		if err != nil {
			return fmt.Errorf("insert outbox message: %w", err)
		}

		return nil
	}); err != nil {
		return fmt.Errorf("run job transaction: %w", err)
	}

	return nil
}

// Retry error job. Admins can retry any job; users can only retry their own jobs.
// JobID is required. If IsAdmin is false, UserID is required and the UserID must match the job's owner.
// If isAdmin is true, UserID can be nil, but it is ignored even if supplied.
func (s *PostgresJobStore) RetryJob(ctx context.Context, isAdmin bool, jobID uuid.UUID, userID *uuid.UUID) error {

	tx := sysdb.NewTxRun(s.Pool())

	if err := tx.Run(ctx, func(ctx context.Context, tx pgx.Tx) error {

		args := pgx.NamedArgs{
			"id":       jobID,
			"user_id":  userID,
			"is_admin": isAdmin,
		}

		tag, err := tx.Exec(ctx, RetryJobSql, args)
		if err != nil {
			return fmt.Errorf("retry job: %w", err)
		}

		if tag.RowsAffected() == 0 {
			return fmt.Errorf("retry job: job not found or not eligible for retry")
		}

		_, err = tx.Exec(ctx, RetryJobOutboxSql, args)
		if err != nil {
			return fmt.Errorf("retry job outbox: %w", err)
		}

		return nil
	}); err != nil {
		return fmt.Errorf("run job transaction: %w", err)
	}

	return nil
}

func (s *PostgresJobStore) UserDeleteJob(ctx context.Context, userID, jobID uuid.UUID) error {
	_, err := s.Pool().Exec(ctx, UserDeleteJobSql,
		pgx.NamedArgs{
			"user_id": userID,
			"id":      jobID,
		})
	if err != nil {
		return fmt.Errorf("delete job: %w", err)
	}
	return nil
}

func (s *PostgresJobStore) UserDeleteJobs(ctx context.Context, userID uuid.UUID, jobIDs []uuid.UUID) error {
	_, err := s.Pool().Exec(ctx, UserDeleteJobsSql,
		pgx.NamedArgs{
			"user_id": userID,
			"ids":     jobIDs,
		})

	if err != nil {
		return fmt.Errorf("delete jobs: %w", err)
	}

	return nil
}

func (s *PostgresJobStore) DeleteJob(ctx context.Context, jobID uuid.UUID) error {
	_, err := s.Pool().Exec(ctx, DeleteJobSql,
		pgx.NamedArgs{
			"id": jobID,
		})
	if err != nil {
		return fmt.Errorf("delete job: %w", err)
	}
	return nil
}

func (s *PostgresJobStore) DeleteJobs(ctx context.Context, jobIDs []uuid.UUID) error {
	_, err := s.Pool().Exec(ctx, DeleteJobsSql,
		pgx.NamedArgs{

			"ids": jobIDs,
		})

	if err != nil {
		return fmt.Errorf("delete jobs: %w", err)
	}

	return nil
}

// List all jobs for a given user.
// Page size will be clamped to the range [1, PageSize].
// Page numbers start at 1.
// func (s *PostgresJobStore) SearchJobs(ctx context.Context,
// 	userID uuid.UUID,
// 	jobTypes []string,
// 	page *sysdb.RecordPage) (*JobSearchResult, error) {

// 	if page == nil {
// 		page = sysdb.DefaultRecordPage
// 	}

// 	params := pgx.NamedArgs{
// 		"user_id":      userID,
// 		"max_age_days": s.MaxAgeDays,
// 	}

// 	stats, err := s.countJobs(ctx,
// 		CountUserJobsSql,
// 		params,
// 		page,
// 	)

// 	if err != nil {
// 		return nil, fmt.Errorf("count jobs: %w", err)
// 	}

// 	params = pgx.NamedArgs{
// 		"user_id":      userID,
// 		"max_age_days": s.MaxAgeDays,
// 		"limit":        page.PageSize,
// 		"offset":       (page.Page - 1) * page.PageSize,
// 	}

// 	if len(jobTypes) > 0 {
// 		params["types"] = jobTypes
// 	}

// 	txRun := sysdb.NewTxRun(s.Pool())

// 	jobList := make([]*jobs.Job, 0)

// 	if err := txRun.RunTx(ctx, func(ctx context.Context, tx pgx.Tx) error {

// 		rows, err := tx.Query(ctx,
// 			SearchUserJobsSql,
// 			params,
// 		)

// 		if err != nil {
// 			return fmt.Errorf("list jobs: %w, sql: %s", err, SearchUserJobsSql)
// 		}
// 		defer rows.Close()

// 		//log.Debug().Msgf("listing jobs for user %s, page %v, query %s", params["user_id"], params["page"], sql)

// 		for rows.Next() {

// 			var job jobs.Job

// 			if err := rows.Scan(&job.ID,
// 				&job.Name,
// 				&job.Type,
// 				&job.Status,
// 				&job.ErrorMessage,
// 				&job.CreatedAt,
// 				&job.UpdatedAt); err != nil {
// 				return fmt.Errorf("scan job: %w", err)
// 			}

// 			jobList = append(jobList, &job)
// 		}

// 		if err := rows.Err(); err != nil {
// 			log.Debug().Msgf("error listing jobs: %v", err)
// 			return fmt.Errorf("list jobs: %w", err)
// 		}

// 		// get all files for all jobs and allocate to each job

// 		return s.addJobFilesToJobsTx(ctx, tx, jobList)
// 	}); err != nil {
// 		return nil, fmt.Errorf("search jobs tx: %w", err)
// 	}

// 	results := NewJobSearchResult(jobList, stats)

// 	return results, nil
// }

// SearchJobs searches for jobs, optionally filtering by user IDs and job types.
// Admins can search across all users; non-admins are restricted to the supplied user IDs.
// Deleted jobs are excluded unless keepDeleted is true.
// maxAgeDays controls the age filter in days, typically users see last 30 days, and page controls pagination.
func (s *PostgresJobStore) SearchJobs(ctx context.Context,
	isAdmin bool,
	userIDs []uuid.UUID,
	jobTypes []string,
	keepDeleted bool,
	maxAgeDays int,
	page *sysdb.RecordPage) (*JobSearchResult, error) {

	if page == nil {
		page = sysdb.DefaultRecordPage
	}

	// Non admins must supply their own user name only
	if !isAdmin && len(userIDs) != 1 {
		return nil, fmt.Errorf("non-admin users must supply their own user ID")
	}

	// first count records

	params := pgx.NamedArgs{
		"is_admin":     isAdmin,
		"user_ids":     userIDs,
		"types":        jobTypes,
		"keep_deleted": keepDeleted,
		"max_age_days": maxAgeDays,
		"limit":        page.PageSize,
		"offset":       (page.Page - 1) * page.PageSize,
	}

	if len(jobTypes) > 0 {
		params["types"] = jobTypes
	}

	env.Debug().Msgf("searching jobs with params: %+v", params)

	var count int
	jobList := make([]*jobs.Job, 0, 10)

	txRun := sysdb.NewTxRun(s.Pool()).ReadOnly(true)

	if err := txRun.Run(ctx, func(ctx context.Context, tx pgx.Tx) error {

		if err := tx.QueryRow(ctx, CountJobsSql, params).Scan(&count); err != nil {
			return fmt.Errorf("count jobs: %w", err)
		}

		rows, err := tx.Query(ctx,
			SearchJobsSql,
			params,
		)

		if err != nil {
			return fmt.Errorf("list jobs: %w, sql: %s", err, SearchJobsSql)
		}

		defer rows.Close()

		for rows.Next() {
			var userID *uuid.UUID
			var userEmail *string
			var userName *string
			job := &jobs.Job{ClientInfo: &client.ClientInfo{}}

			if err := rows.Scan(&userID,
				&userEmail,
				&userName,
				&job.ID,
				&job.Name,
				&job.Type,
				&job.Status,
				&job.ClientInfo.ClientIP,
				&job.ClientInfo.UserAgent,
				&job.RetryCount,
				&job.ErrorMessage,
				&job.CreatedAt,
				&job.UpdatedAt); err != nil {
				return fmt.Errorf("scan job: %w", err)
			}

			// Add the job user to the job if present
			if isAdmin && userID != nil && userEmail != nil {
				email, err := webforms.ParseEmailAddress(*userEmail)
				if err != nil {
					return fmt.Errorf("parse user email: %w", err)
				}

				job.User = &users.User{
					ID:    *userID,
					Email: email,
					Name:  *userName,
				}
			}

			jobList = append(jobList, job)
		}

		if err := rows.Err(); err != nil {
			env.Debug().Msgf("error listing jobs: %v", err)
			return fmt.Errorf("list jobs: %w", err)
		}

		// get all files for all jobs and allocate to each job

		if err := s.addJobFilesToJobsTx(ctx, tx, jobList); err != nil {
			return fmt.Errorf("add job files: %w", err)
		}

		return nil
	}); err != nil {
		return nil, fmt.Errorf("search jobs tx: %w", err)
	}

	stats := sysdb.NewRecordStats(count, page.PageSize)
	results := NewJobSearchResult(jobList, stats)

	return results, nil
}

// Adds the associated job files to each job in the job list within the given transaction.
func (s *PostgresJobStore) addJobFilesToJobsTx(ctx context.Context,
	tx pgx.Tx,
	jobList []*jobs.Job) error {
	if len(jobList) == 0 {
		return nil
	}

	ids := make([]uuid.UUID, 0, len(jobList))
	jobMap := make(map[uuid.UUID]*jobs.Job, len(jobList))

	for _, job := range jobList {
		ids = append(ids, job.ID)
		jobMap[job.ID] = job
	}

	fileRows, err := tx.Query(ctx,
		ListJobFilesSql,
		pgx.NamedArgs{
			"ids": ids,
		})

	if err != nil {
		return fmt.Errorf("list job files: %w", err)
	}

	defer fileRows.Close()

	for fileRows.Next() {

		var jobID uuid.UUID

		// S3 object ID may be NULL for files without an S3 object.
		var s3ObjectID *uuid.UUID
		var s3ObjectKey *string
		var s3CreatedAt *time.Time
		var s3UpdatedAt *time.Time

		file := userfiles.UserFile{}

		jobFile := jobs.JobFile{}

		if err := fileRows.Scan(&jobID,
			&jobFile.ID,
			&jobFile.Role,
			&jobFile.CreatedAt,
			&jobFile.UpdatedAt,
			&file.ID,
			&file.Name,
			&file.ContentType,
			&file.Origin,
			&file.Size,
			&file.CreatedAt,
			&file.UpdatedAt,
			&s3ObjectID,
			&s3ObjectKey,
			&s3CreatedAt,
			&s3UpdatedAt,
		); err != nil {
			return fmt.Errorf("scan job file: %w", err)
		}

		// Don't set the S3 object if the id is set to the zero UUID.
		if s3ObjectID != nil && *s3ObjectID != uuid.Nil() {
			// Also attach file to s3 object
			file.S3Object = &files.UserS3Object{ID: *s3ObjectID,
				Key:       *s3ObjectKey,
				CreatedAt: *s3CreatedAt, UpdatedAt: *s3UpdatedAt}
		}

		jobFile.File = &file

		jobMap[jobID].Files = append(jobMap[jobID].Files, &jobFile)
	}

	if err := fileRows.Err(); err != nil {
		return fmt.Errorf("list job files: %w", err)
	}

	return nil
}

func (s *PostgresJobStore) FindJobFileById(ctx context.Context,
	userID uuid.UUID,
	jobFileID uuid.UUID) (*jobs.JobFile, error) {

	params := pgx.NamedArgs{
		"id":      jobFileID,
		"user_id": userID,
		//"max_age_days": s.MaxAgeDays,
	}

	env.Debug().Msgf("finding job file for user %s, file %s, query %s, params %v", userID, jobFileID, JobFileSql, params)

	row := s.Pool().QueryRow(ctx,
		JobFileSql,
		params)

	var jobID uuid.UUID

	// S3 object ID may be NULL for files without an S3 object.
	var s3ObjectID *uuid.UUID
	var s3ObjectKey *string
	var s3CreatedAt *time.Time
	var s3UpdatedAt *time.Time

	file := userfiles.UserFile{}

	jobFile := jobs.JobFile{}

	if err := row.Scan(&jobID,
		&jobFile.ID,
		&jobFile.Role,
		&jobFile.CreatedAt,
		&jobFile.UpdatedAt,
		&file.ID,
		&file.Name,
		&file.ContentType,
		&file.Size,
		&file.CreatedAt,
		&file.UpdatedAt,
		&s3ObjectID,
		&s3ObjectKey,
		&s3CreatedAt,
		&s3UpdatedAt); err != nil {

		return nil, fmt.Errorf("find job file by id: %w", err)
	}

	if s3ObjectID != nil && *s3ObjectID != uuid.Nil() {
		file.S3Object = &files.UserS3Object{ID: *s3ObjectID,
			Key:       *s3ObjectKey,
			CreatedAt: *s3CreatedAt, UpdatedAt: *s3UpdatedAt}
	}

	// Attach file to job
	jobFile.File = &file

	return &jobFile, nil
}

func (s *PostgresJobStore) InsertJobFiles(ctx context.Context,
	tx pgx.Tx,
	job *jobs.Job) error {
	if len(job.Files) == 0 {
		return nil
	}

	for _, jobFile := range job.Files {
		env.Debug().Msgf("Inserting job file: %v, file: %v", jobFile, jobFile.File)

		// The s3 object is inserted using the bucket
		// defined in the s3db. it will ignore any bucket info
		// already in the job. when the job file is reconstructed
		// from the db, it will be correctly associated with its bucket
		if err := s.UserS3DB.InsertS3ObjectTx(ctx, tx, jobFile.File); err != nil {
			return fmt.Errorf("insert object: %w", err)
		}

		params := pgx.NamedArgs{
			"job_id":  job.ID,
			"role":    jobFile.Role,
			"file_id": jobFile.File.ID,
			"origin":  jobFile.File.Origin,
		}

		if _, err := tx.Exec(ctx,
			InsertJobFileSql,
			params); err != nil {
			return fmt.Errorf("insert job file: %w", err)
		}
	}

	return nil
}

func (s *PostgresJobStore) JobFileOneHourPresignedUrl(ctx context.Context,
	userID uuid.UUID,
	jobFileID uuid.UUID) (*web.SignedURL, error) {

	jobFile, err := s.FindJobFileById(ctx, userID, jobFileID)
	if err != nil {
		return nil, fmt.Errorf("generate presigned URL: %w", err)
	}

	env.Debug().Msgf("generating presigned URL for job file %s, S3 object %s", jobFileID, jobFile.File.S3Object.Key)

	signedURL, err := s.CloudFrontJobStore.OneHourPresignedUrl(jobFile)
	if err != nil {
		return nil, fmt.Errorf("generate presigned URL: %w", err)
	}

	return signedURL, nil
}

func (s *PostgresJobStore) FlushJobs(ctx context.Context) error {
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

	if err := s.addJobFilesToJobsTx(ctx, tx, jobList); err != nil {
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

		// job has been sent to the queue, now delete it from the outbox
		// if _, err := tx.Exec(ctx,
		// 	DeleteOutboxJobSql,
		// 	pgx.NamedArgs{
		// 		"job_id": job.ID,
		// 	}); err != nil {
		// 	return fmt.Errorf("mark job %s published: %w", job.ID, err)
		// }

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

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit published jobs: %w", err)
	}

	return nil
}
