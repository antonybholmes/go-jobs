package db

import (
	"context"
	_ "embed"
	"fmt"
	"time"
	"uuid"

	"github.com/antonybholmes/go-jobs"
	sysdb "github.com/antonybholmes/go-sys/db"
	"github.com/antonybholmes/go-sys/log"
	"github.com/antonybholmes/go-users"
	awsuser "github.com/antonybholmes/go-users/aws"
	awsdb "github.com/antonybholmes/go-users/db/aws"
	userfiles "github.com/antonybholmes/go-users/files"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type (
	TypeID int

	PostgresJobStore struct {
		UserS3DB   *awsdb.UserS3DBStore
		MaxAgeDays int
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
		SearchJobs(ctx context.Context, userID string, types []jobs.JobType, maxAgeDays int, page *sysdb.RecordPage) (*JobSearchResult, error)
		AdminSearchJobs(ctx context.Context, types []jobs.JobType, maxAgeDays int, page *sysdb.RecordPage) (*JobSearchResult, error)
		UserDeleteJob(ctx context.Context, userID string, jobID string) error
		UserDeleteJobs(ctx context.Context, userID string, jobIDs []string) error
	}
)

const (
	MaxAgeDays = 30

	// Count all jobs for a specific user, excluding soft deleted jobs.
	// Count all jobs for all users, excluding soft deleted jobs.
	CountUserJobsSql = `SELECT 
			COUNT(j.id) 
		FROM jobs.jobs j
		JOIN jobs.types jt ON j.type_id = jt.id
		WHERE 
			j.user_id = @user_id::uuid AND 
			j.deleted_at IS NULL AND 
			(@types::text[] IS NULL OR jt.name = ANY(@types::text[]))`

	CountAllJobsSql = `SELECT 
			COUNT(j.id) 
		FROM jobs.jobs j
		JOIN jobs.types jt ON j.type_id = jt.id
		WHERE 
			(@types::text[] IS NULL OR jt.name = ANY(@types::text[]))`

	// If job already exists, update its status.
	InsertJobSql = `INSERT INTO jobs.jobs
		(id, user_id, name, type_id, status_id, client_ip, user_agent, created_at, updated_at)
		VALUES 
		(@id::uuid, @user_id::uuid, @name, @type_id, @status_id, @client_ip, @user_agent, @created_at, @updated_at)
		ON CONFLICT (id) 
		DO UPDATE SET
			status_id = EXCLUDED.status_id,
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
			status_id = @status_id, 
			updated_at = NOW() 
		WHERE id = @id::uuid`

	// Inserting job files associated with a job. If they exist, do nothing
	// InsertJobFilesSql = `INSERT INTO jobs.files
	// 	(id, job_id, file_role_id, object_key, filename, content_type, size_bytes)
	// 	VALUES
	// 	(@id::uuid, @job_id::uuid, @file_role_id, @object_key, @filename, @content_type, @size_bytes)
	// 	ON CONFLICT (id) DO NOTHING`

	InsertJobFileSql = `INSERT INTO jobs.files 
		(job_id, file_role_id, file_id, s3_object_id)
		VALUES 
		(@job_id::uuid, @file_role_id, @file_id::uuid, @s3_object_id::uuid)
		ON CONFLICT (job_id, file_role_id, file_id, s3_object_id) DO UPDATE SET updated_at = NOW()`

	SelectJobUserInfoSql = `SELECT 
		user_id, 
		name as type
		FROM jobs.jobs JOIN jobs.types ON jobs.type_id = jobs.types.id 
		WHERE jobs.id = @id::uuid`

	// Search jobs for a specific user with optional filters for job types and age.
	// This will exclude jobs that have been soft deleted.
	SearchUserJobsSql = `SELECT 
			j.id, 
			u.id as user_id, 
			j.name,
			jt.name as type, 
			js.name as status,
			j.created_at,
			j.updated_at
		FROM jobs.jobs j
		JOIN users u ON j.user_id = u.id
		JOIN jobs.statuses js ON j.status_id = js.id
		JOIN jobs.types jt ON j.type_id = jt.id
		WHERE 
			j.user_id = @user_id::uuid AND 
			j.deleted_at IS NULL AND 
			(@types::text[] IS NULL OR jt.name = ANY(@types::text[])) AND
			-- no older than 30 days
			(@max_age_days < 0 OR j.created_at >= NOW() - (@max_age_days * INTERVAL '1 day'))
		ORDER BY
			-- order by creation date and status e.g. submitted, dispatched, running, completed, failed
			j.created_at DESC,
			js.id DESC
		LIMIT @limit OFFSET @offset`

	AdminSearchJobsSql = `SELECT 
			j.id, 
			u.id as user_id, 
			u.email as user_email,
			u.name as user_name,
			j.name,
			jt.name as type, 
			js.name as status,
			j.client_ip::text,
			j.created_at,
			j.updated_at
		FROM jobs.jobs j
		LEFT JOIN users u ON j.user_id = u.id
		JOIN jobs.statuses js ON j.status_id = js.id
		JOIN jobs.types jt ON j.type_id = jt.id
		WHERE 
			(@types::text[] IS NULL OR jt.name = ANY(@types::text[])) AND
			-- no older than 30 days
			(@max_age_days < 0 OR j.created_at >= NOW() - (@max_age_days * INTERVAL '1 day'))
		ORDER BY
			-- order by creation date and status e.g. submitted, dispatched, running, completed, failed
			j.created_at DESC,
			j.user_id DESC,
			js.id DESC
		LIMIT @limit OFFSET @offset`

	ListJobFilesSql = `SELECT
			jf.id as job_file_id,
			jf.job_id,
			fr.name as role,
			jf.created_at as job_file_created_at,
			jf.updated_at as job_file_updated_at,
			f.id as file_id,
			f.user_id as file_user_id,
			f.filename,
			f.content_type,
			f.size_bytes,
			f.created_at as file_created_at,
			f.updated_at as file_updated_at,
			s3.id as object_id,
			s3.object_key,
			s3.created_at as s3_created_at,
			s3.updated_at as s3_updated_at
		FROM jobs.files AS jf
		JOIN files.files f ON jf.file_id = f.id
		JOIN s3.objects s3 ON f.id = s3.file_id
		JOIN jobs.file_roles AS fr ON jf.file_role_id = fr.id
		WHERE 
			jf.job_id = ANY(@ids::uuid[])`

	// Must be a valid job file ID and belong to the specified user.
	JobFileSql = `SELECT
				jf.id as job_file_id,
				jf.job_id,
				fr.name as role,
				jf.created_at as job_file_created_at,
				jf.updated_at as job_file_updated_at,
				f.id as file_id,
				f.user_id as file_user_id,
				f.filename,
				f.content_type,
				f.size_bytes,
				f.created_at as file_created_at,
				f.updated_at as file_updated_at,
				s3.id as object_id,
				s3.object_key,
				s3.created_at as s3_created_at,
				s3.updated_at as s3_updated_at
		FROM jobs.files AS jf
		JOIN files.files f ON jf.file_id = f.id
		JOIN s3.objects s3 ON f.id = s3.file_id
		JOIN jobs.jobs j ON jf.job_id = j.id
		JOIN jobs.file_roles AS fr ON jf.file_role_id = fr.id
		WHERE 
			jf.id = @id::uuid AND 
			j.user_id = @user_id::uuid`

	// Special, known job status IDs for the system
	JobStatusSubmittedID  TypeID = 1
	JobStatusDispatchedID TypeID = 2
	JobStatusStartedID    TypeID = 3
	JobStatusCompletedID  TypeID = 4
	JobStatusFailedID     TypeID = 5
	JobStatusCancelledID  TypeID = 6

	// Known file type IDs for the system
	FileRoleInputID  TypeID = 1
	FileRoleOutputID TypeID = 2
)

var (
	JobStatusMap = map[jobs.JobStatus]TypeID{
		jobs.JobStatusSubmitted:  JobStatusSubmittedID,
		jobs.JobStatusDispatched: JobStatusDispatchedID,
		jobs.JobStatusStarted:    JobStatusStartedID,
		jobs.JobStatusCompleted:  JobStatusCompletedID,
		jobs.JobStatusError:      JobStatusFailedID,
		jobs.JobStatusCancelled:  JobStatusCancelledID,
	}

	JobTypeMap = map[jobs.JobType]TypeID{
		jobs.JobTypeTest:   1,
		jobs.JobTypeCrispr: 2,
	}

	FileRoleMap = map[jobs.FileRole]TypeID{
		jobs.FileRoleInput:  FileRoleInputID,
		jobs.FileRoleOutput: FileRoleOutputID,
	}
)

func NewJobSearchResult(jobs []*jobs.Job, stats *sysdb.RecordStats) *JobSearchResult {
	return &JobSearchResult{
		Jobs:  jobs,
		Stats: stats,
	}
}

func NewPostgresStore(db *awsdb.UserS3DBStore) *PostgresJobStore {
	return &PostgresJobStore{
		UserS3DB:   db,
		MaxAgeDays: MaxAgeDays,
	}
}

func (s *PostgresJobStore) Pool() *pgxpool.Pool {
	return s.UserS3DB.Pool()
}

// SetMaxAgeDays sets the maximum age of jobs and files to be considered.
// A negative value disables the filter.
func (s *PostgresJobStore) SetMaxAgeDays(maxAgeDays int) *PostgresJobStore {
	s.MaxAgeDays = maxAgeDays
	return s
}

func (s *PostgresJobStore) InsertJob(ctx context.Context, job *jobs.Job) error {

	tx, err := s.UserS3DB.Pool().Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin job transaction: %w", err)
	}

	defer tx.Rollback(context.Background())

	log.Debug().Msgf("Inserting job:  %s", InsertJobSql)

	args := pgx.NamedArgs{
		"id":        job.ID,
		"status_id": JobStatusMap[job.Status],
	}

	var sql string

	// We need only basic job info
	sql = UpdateJobStatusSql

	if job.Status == jobs.JobStatusSubmitted {
		typeID, ok := JobTypeMap[job.Type]
		if !ok {
			return fmt.Errorf("unknown job type: %s", job.Type)
		}

		sql = InsertJobSql

		// Insertions need extra fields for new jobs
		args["name"] = job.Name
		args["type_id"] = typeID
		args["client_ip"] = job.ClientIP
		args["user_agent"] = job.UserAgent
		args["created_at"] = job.CreatedAt
		args["updated_at"] = job.UpdatedAt
		args["user_id"] = nil

		// User ids are optional in jobs
		if job.User != nil {
			args["user_id"] = job.User.ID
		}
	}

	log.Debug().Msgf("Inserting job with args: %v", args)

	// For idempotency, job will fail insert if we try to insert a duplicate job ID.
	_, err = tx.Exec(ctx,
		sql,
		args)

	if err != nil {
		log.Error().Err(err).Msg("Failed to insert job")
		return fmt.Errorf("insert job: %w", err)
	}

	log.Debug().Msgf("Inserting job files: %v", job.Files)

	// Insert job files associated with the job
	err = s.InsertJobFiles(ctx, tx, job)

	if err != nil {
		log.Error().Err(err).Msg("Failed to insert job files")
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

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit job transaction: %w", err)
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
func (s *PostgresJobStore) SearchJobs(ctx context.Context,
	userID uuid.UUID,
	jobTypes []string,
	page *sysdb.RecordPage) (*JobSearchResult, error) {

	if page == nil {
		page = sysdb.DefaultRecordPage
	}

	params := pgx.NamedArgs{
		"user_id":      userID,
		"max_age_days": s.MaxAgeDays,
	}

	stats, err := s.countJobs(ctx,
		CountUserJobsSql,
		params,
		page,
	)

	if err != nil {
		return nil, fmt.Errorf("count jobs: %w", err)
	}

	params = pgx.NamedArgs{
		"user_id":      userID,
		"max_age_days": s.MaxAgeDays,
		"limit":        page.PageSize,
		"offset":       (page.Page - 1) * page.PageSize,
	}

	if len(jobTypes) > 0 {
		params["types"] = jobTypes
	}

	txRun := sysdb.NewTxRun(s.Pool())

	jobList := make([]*jobs.Job, 0)

	if err := txRun.RunTx(ctx, func(ctx context.Context, tx pgx.Tx) error {

		rows, err := tx.Query(ctx,
			SearchUserJobsSql,
			params,
		)

		if err != nil {
			return fmt.Errorf("list jobs: %w, sql: %s", err, SearchUserJobsSql)
		}
		defer rows.Close()

		//log.Debug().Msgf("listing jobs for user %s, page %v, query %s", params["user_id"], params["page"], sql)

		for rows.Next() {

			var job jobs.Job
			var userID *uuid.UUID

			if err := rows.Scan(&job.ID,
				&userID,
				&job.Name,
				&job.Type,
				&job.Status,
				&job.CreatedAt,
				&job.UpdatedAt); err != nil {
				return fmt.Errorf("scan job: %w", err)
			}

			// Add the job user to the job if present
			if userID != nil {
				job.User = &users.User{
					ID: *userID,
				}
			}

			jobList = append(jobList, &job)
		}

		if err := rows.Err(); err != nil {
			log.Debug().Msgf("error listing jobs: %v", err)
			return fmt.Errorf("list jobs: %w", err)
		}

		// get all files for all jobs and allocate to each job

		return s.addJobFilesToJobs(ctx, tx, jobList)
	}); err != nil {
		return nil, fmt.Errorf("search jobs tx: %w", err)
	}

	results := NewJobSearchResult(jobList, stats)

	return results, nil
}

func (s *PostgresJobStore) AdminSearchJobs(ctx context.Context,
	jobTypes []string,
	page *sysdb.RecordPage) (*JobSearchResult, error) {

	if page == nil {
		page = sysdb.DefaultRecordPage
	}

	// first count records

	params := pgx.NamedArgs{
		"max_age_days": s.MaxAgeDays,
	}

	stats, err := s.countJobs(ctx,
		CountAllJobsSql,
		params,
		page,
	)

	if err != nil {
		return nil, fmt.Errorf("count jobs: %w", err)
	}

	params = pgx.NamedArgs{
		"max_age_days": s.MaxAgeDays,
		"limit":        page.PageSize,
		"offset":       (page.Page - 1) * page.PageSize,
	}

	if len(jobTypes) > 0 {
		params["types"] = jobTypes
	}

	txRun := sysdb.NewTxRun(s.Pool())

	jobList := make([]*jobs.Job, 0)

	if err := txRun.RunTx(ctx, func(ctx context.Context, tx pgx.Tx) error {

		rows, err := tx.Query(ctx,
			AdminSearchJobsSql,
			params,
		)

		if err != nil {
			return fmt.Errorf("list jobs: %w, sql: %s", err, AdminSearchJobsSql)
		}
		defer rows.Close()

		//log.Debug().Msgf("listing jobs for user %s, page %v, query %s", params["user_id"], params["page"], sql)

		for rows.Next() {

			var job jobs.Job
			var userID *uuid.UUID
			var userEmail *string
			var userName *string

			if err := rows.Scan(&job.ID,
				&userID,
				&userEmail,
				&userName,
				&job.Name,
				&job.Type,
				&job.Status,
				&job.ClientIP,
				&job.CreatedAt,
				&job.UpdatedAt); err != nil {
				return fmt.Errorf("scan job: %w", err)
			}

			// Add the job user to the job if present
			if userID != nil {
				job.User = &users.User{
					ID:    *userID,
					Email: *userEmail,
					Name:  *userName,
				}
			}

			jobList = append(jobList, &job)
		}

		if err := rows.Err(); err != nil {
			log.Debug().Msgf("error listing jobs: %v", err)
			return fmt.Errorf("list jobs: %w", err)
		}

		// get all files for all jobs and allocate to each job

		return s.addJobFilesToJobs(ctx, tx, jobList)
	}); err != nil {
		return nil, fmt.Errorf("search jobs tx: %w", err)
	}

	results := NewJobSearchResult(jobList, stats)

	return results, nil
}

func (s *PostgresJobStore) countJobs(ctx context.Context,
	sql string,
	params pgx.NamedArgs,
	page *sysdb.RecordPage) (*sysdb.RecordStats, error) {
	var count int
	if err := s.Pool().QueryRow(ctx, sql, params).Scan(&count); err != nil {
		return nil, fmt.Errorf("count jobs: %w", err)
	}

	//pages := (count + pageSize - 1) / pageSize

	stats := sysdb.NewRecordStats(count, page.PageSize)

	return stats, nil

}

func (s *PostgresJobStore) addJobFilesToJobs(ctx context.Context, tx pgx.Tx, jobList []*jobs.Job) error {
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

		file := userfiles.UserFile{User: &users.User{}}

		jobFile := jobs.JobFile{}

		if err := fileRows.Scan(&jobFile.ID,
			&jobID,
			&jobFile.Role,
			&jobFile.CreatedAt,
			&jobFile.UpdatedAt,
			&file.ID,
			&file.User.ID,
			&file.Name,
			&file.ContentType,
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
			file.S3Object = &awsuser.UserS3Object{ID: *s3ObjectID,
				Key:       *s3ObjectKey,
				CreatedAt: *s3CreatedAt, UpdatedAt: *s3UpdatedAt}
		}

		// Attach file to job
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

	log.Debug().Msgf("finding job file for user %s, file %s, query %s, params %v", userID, jobFileID, JobFileSql, params)

	row := s.Pool().QueryRow(ctx,
		JobFileSql,
		params)

	var jobID uuid.UUID

	// S3 object ID may be NULL for files without an S3 object.
	var s3ObjectID *uuid.UUID
	var s3ObjectKey *string
	var s3CreatedAt *time.Time
	var s3UpdatedAt *time.Time

	file := userfiles.UserFile{User: &users.User{}}

	jobFile := jobs.JobFile{}

	if err := row.Scan(&jobFile.ID,
		&jobID,
		&jobFile.Role,
		&jobFile.CreatedAt,
		&jobFile.UpdatedAt,
		&file.ID,
		&file.User.ID,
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
		file.S3Object = &awsuser.UserS3Object{ID: *s3ObjectID,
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

		log.Debug().Msgf("Inserting job file: %v, file: %v", jobFile, jobFile.File)

		// Default to input for unknown file roles.
		fileRoleID := FileRoleInputID

		// If file appears to be an output file, use the output role.
		if jobFile.Role == jobs.FileRoleOutput {
			fileRoleID = FileRoleOutputID
		}

		if jobFile.File.S3Object == nil {
			return fmt.Errorf("no S3 object associated with job file")
		}

		// The s3 object is inserted using the bucket
		// defined in the s3db. it will ignore any bucket info
		// already in the job. when the job file is reconstructed
		// from the db, it will be correctly associated with its bucket
		err := s.UserS3DB.InsertS3ObjectTx(ctx, tx, jobFile.File)
		if err != nil {
			return fmt.Errorf("insert object: %w", err)
		}

		// link s3 object to job file in the database
		if jobFile.File.S3Object != nil {
			log.Debug().Msgf("Linking S3 object to job file: %v", jobFile.File.S3Object.ID)
		}

		params := pgx.NamedArgs{
			"job_id":       job.ID,
			"file_role_id": fileRoleID,
			"file_id":      jobFile.File.ID,
			"s3_object_id": nil,
		}

		if jobFile.File.S3Object != nil {
			params["s3_object_id"] = jobFile.File.S3Object.ID
		}

		_, err = tx.Exec(ctx,
			InsertJobFileSql,
			params)

		if err != nil {
			return fmt.Errorf("insert job file: %w", err)
		}
	}

	return nil
}
