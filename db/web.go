package db

import (
	"context"
	"fmt"

	"github.com/antonybholmes/go-jobs"
	awsjobs "github.com/antonybholmes/go-jobs/aws"
	awssys "github.com/antonybholmes/go-sys/aws"
	sysdb "github.com/antonybholmes/go-sys/db"
	"github.com/antonybholmes/go-sys/log"
	basemath "github.com/antonybholmes/go-sys/math"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type (
	PostgresWebStore struct {
		pool               *pgxpool.Pool
		cloudFrontJobStore *awsjobs.CloudFrontJobStore
		maxAgeDays         int
	}

	JobWebStore interface {
		CountJobs(ctx context.Context, userID string, jobTypes []string, pageSize int) (*sysdb.RecordStats, error)
		ListJobs(ctx context.Context, userID string, jobTypes []string, page int, pageSize int) ([]*jobs.Job, error)
		FindJobFileById(ctx context.Context, userID string, jobID string) (*jobs.JobFile, error)
		JobFileOneHourPresignedUrl(ctx context.Context, userID string, jobFileID string) (*awssys.SignedURL, error)
	}
)

const (
	PageSize   = 100
	MaxAgeDays = 30

	ListJobsSql = `SELECT 
			j.id, 
			j.user_id, 
			j.email, 
			jt.name as type, 
			js.name as status,
			j.bucket,
			j.created_at,
			j.updated_at
		FROM jobs j
		JOIN job_statuses js ON j.status_id = js.id
		JOIN job_types jt ON j.type_id = jt.id
		WHERE 
			j.user_id = @user_id::uuid AND 
			(@types::text[] IS NULL OR jt.name = ANY(@types::text[])) AND
			-- no older than 30 days
			(@max_age_days < 0 OR j.created_at >= NOW() - (@max_age_days * INTERVAL '1 day'))
		ORDER BY 
			jt.name DESC,
			js.name DESC,
			j.created_at DESC
		LIMIT @limit OFFSET @offset`

	ListJobFilesSql = `SELECT
			f.id,	
			f.job_id,
			ft.name as type,
			f.object_key,
			f.filename,
			f.content_type,
			f.size_bytes,
			f.created_at,
			f.updated_at
		FROM files AS f
		JOIN file_types AS ft ON f.file_type_id = ft.id
		WHERE 
			f.job_id = ANY(@ids::uuid[]) AND
			(@max_age_days < 0 OR f.created_at >= NOW() - (@max_age_days * INTERVAL '1 day'))`

	// Must be a valid job file ID and belong to the specified user.
	JobFileSql = `SELECT
			f.id,	
			f.job_id,
			ft.name as type,
			f.object_key,
			f.filename,
			f.content_type,
			f.size_bytes,
			f.created_at,
			f.updated_at
		FROM files AS f
		JOIN file_types AS ft ON f.file_type_id = ft.id
		JOIN jobs j ON f.job_id = j.id
		WHERE 
			f.job_id = @id::uuid AND 
			j.user_id = @user_id::uuid AND
			(@max_age_days < 0 OR j.created_at >= NOW() - (@max_age_days * INTERVAL '1 day'))`

	CountJobsSql = `SELECT 
			COUNT(j.id) 
		FROM jobs j
		JOIN job_types jt ON j.type_id = jt.id
		WHERE 
			j.user_id = @user_id::uuid AND 
			(@types::text[] IS NULL OR jt.name = ANY(@types::text[]))`
)

// Store for the web compoments to list jobs etc.
// This is designed for read only access and to generate
// links to job files via presigned URLs.
func NewPostgresWebStore(ctx context.Context,
	databaseURL string,
	cloudFrontJobStore *awsjobs.CloudFrontJobStore) *PostgresWebStore {
	pool, err := pgxpool.New(ctx, databaseURL)

	if err != nil {
		log.Fatal().Msgf("configure PostgreSQL: %v", err)
	}

	return &PostgresWebStore{
		pool:               pool,
		cloudFrontJobStore: cloudFrontJobStore,
		maxAgeDays:         MaxAgeDays,
	}
}

// SetMaxAgeDays sets the maximum age of jobs and files to be considered.
// A negative value disables the age filter.
func (s *PostgresWebStore) SetMaxAgeDays(maxAgeDays int) *PostgresWebStore {
	s.maxAgeDays = maxAgeDays
	return s
}

// CountJobs returns the total number of jobs and pagination statistics for a given user.
// Page size will be clamped to the range [1, PageSize].
func (s *PostgresWebStore) CountJobs(ctx context.Context,
	userID string,
	jobTypes []string,
	pageSize int) (*sysdb.RecordStats, error) {
	// Must request at least one job per page and no more than PageSize.
	pageSize = basemath.Clamp(pageSize, 1, PageSize)

	params := pgx.NamedArgs{
		"user_id":      userID,
		"max_age_days": s.maxAgeDays,
	}

	if len(jobTypes) > 0 {
		params["types"] = jobTypes
	}

	var count int

	if err := s.pool.QueryRow(ctx, CountJobsSql, params).Scan(&count); err != nil {
		return nil, fmt.Errorf("count jobs: %w", err)
	}

	pages := (count + pageSize - 1) / pageSize

	stats := sysdb.RecordStats{Count: count, Pages: pages, PageSize: pageSize}

	return &stats, nil
}

// List all jobs for a given user.
// Page size will be clamped to the range [1, PageSize].
func (s *PostgresWebStore) ListJobs(ctx context.Context,
	userID string,
	jobTypes []string,
	page int,
	pageSize int) ([]*jobs.Job, error) {
	// user cannot request more than PageSize jobs per page.
	pageSize = basemath.Clamp(pageSize, 1, PageSize)

	params := pgx.NamedArgs{
		"user_id": userID,
		"limit":   pageSize,
		"offset":  (page - 1) * pageSize,
	}

	if len(jobTypes) > 0 {
		params["types"] = jobTypes
	}

	rows, err := s.pool.Query(ctx,
		ListJobsSql,
		params)

	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	defer rows.Close()

	jobList := make([]*jobs.Job, 0)

	for rows.Next() {
		var job jobs.Job
		if err := rows.Scan(&job.ID,
			&job.User.ID,
			&job.User.Email,
			&job.Type,
			&job.Status,
			&job.Bucket,
			&job.CreatedAt,
			&job.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan job: %w", err)
		}
		jobList = append(jobList, &job)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}

	// get all files for all jobs and allocate to each job

	ids := make([]string, 0, len(jobList))
	jobMap := make(map[string]*jobs.Job, len(jobList))

	for _, job := range jobList {
		ids = append(ids, job.ID)
		jobMap[job.ID] = job
	}

	if len(ids) > 0 {
		fileRows, err := s.pool.Query(ctx,
			ListJobFilesSql,
			pgx.NamedArgs{
				"ids":          ids,
				"max_age_days": s.maxAgeDays,
			})

		if err != nil {
			return nil, fmt.Errorf("list job files: %w", err)
		}

		defer fileRows.Close()

		for fileRows.Next() {
			var jobID string
			var file jobs.JobFile
			if err := fileRows.Scan(&file.ID,
				&jobID,
				&file.Type,
				&file.ObjectKey,
				&file.Filename,
				&file.ContentType,
				&file.SizeBytes,
				&file.CreatedAt,
				&file.UpdatedAt); err != nil {
				return nil, fmt.Errorf("scan job file: %w", err)
			}

			jobMap[jobID].Files = append(jobMap[jobID].Files, &file)
		}

		if err := fileRows.Err(); err != nil {
			return nil, fmt.Errorf("list job files: %w", err)
		}
	}

	return jobList, nil
}

func (s *PostgresWebStore) FindJobFileById(ctx context.Context,
	userID string,
	jobFileID string) (*jobs.JobFile, error) {
	row := s.pool.QueryRow(ctx,
		JobFileSql,
		pgx.NamedArgs{
			"user_id":      userID,
			"id":           jobFileID,
			"max_age_days": s.maxAgeDays,
		})

	var file jobs.JobFile
	var jobIDScan string
	if err := row.Scan(&file.ID,
		&jobIDScan,
		&file.Type,
		&file.ObjectKey,
		&file.Filename,
		&file.ContentType,
		&file.SizeBytes,
		&file.CreatedAt,
		&file.UpdatedAt); err != nil {

		return nil, fmt.Errorf("find job file by id: %w", err)
	}

	return &file, nil
}

func (s *PostgresWebStore) JobFileOneHourPresignedUrl(ctx context.Context,
	userID string,
	jobFileID string) (*awssys.SignedURL, error) {

	file, err := s.FindJobFileById(ctx, userID, jobFileID)
	if err != nil {
		return nil, fmt.Errorf("generate presigned URL: %w", err)
	}

	signedURL, err := s.cloudFrontJobStore.JobFileOneHourPresignedUrl(file)
	if err != nil {
		return nil, fmt.Errorf("generate presigned URL: %w", err)
	}

	return signedURL, nil
}
