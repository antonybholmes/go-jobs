package jobs

import (
	"context"
	"time"
	"uuid"

	sysdb "github.com/antonybholmes/go-sys/db"
	"github.com/antonybholmes/go-users"
	userfiles "github.com/antonybholmes/go-users/files"
)

type (
	JobType          string
	JobStatus        string
	FileRole         string
	JobQueueItemType string

	JobFile struct {
		File *userfiles.UserFile `json:"file"`
		Role FileRole            `json:"role"`
		sysdb.UUIDEntity
	}

	// Job represents a unit of work to be processed.
	Job struct {
		sysdb.UUIDEntity
		User *users.User `json:"user,omitempty"`

		Type JobType `json:"type,omitempty"`

		ErrorMessage string `json:"errorMessage,omitempty"`
		ClientIP     string `json:"clientIP,omitempty"`
		UserAgent    string `json:"userAgent,omitempty"`
		RetryCount   int    `json:"retryCount,omitempty"`

		// The S3 bucket where job files are stored.
		// This is not exposed in the JSON representation since users
		// do not need to see the underlying storage details.
		//Bucket    string     `json:"bucket,omitempty"`
		Status JobStatus `json:"status,omitempty"`

		Files []*JobFile `json:"jobFiles,omitempty"`
	}

	// MailQueue defines the interface for sending mail items to a queue
	JobQueue interface {
		SendJob(ctx context.Context, job *Job) error
	}

	JobStore interface {
		CreateJob(ctx context.Context, job Job) error
	}

	Payload struct {
		DataType string `json:"dataType"`
		Data     string `json:"data"`
	}
)

const (
	JobTypeCrispr JobType = "crispr"
	JobTypeTest   JobType = "test"
	JobTypeXlsx   JobType = "xlsx"

	FileRoleInput  FileRole = "input"
	FileRoleOutput FileRole = "output"

	JobStatusSubmitted JobStatus = "submitted"
	//JobStatusQueued     JobStatus = "queued"
	JobStatusDispatched JobStatus = "dispatched"
	JobStatusStarted    JobStatus = "started"
	JobStatusCompleted  JobStatus = "completed"
	JobStatusError      JobStatus = "error"
	JobStatusCancelled  JobStatus = "cancelled"
	//JobStatusFailed     JobStatus = "failed"

	JobQueueItemTypeSubmit JobQueueItemType = "submit"
	JobQueueItemTypeStatus JobQueueItemType = "status"
)

var (
	nyLoc, _ = time.LoadLocation("America/New_York")
)

func NewJobFile(file *userfiles.UserFile, fileType FileRole) *JobFile {
	id := uuid.NewV7()

	jobFile := JobFile{
		ID:   id,
		Role: fileType,
		File: file,
		//S3Object: file.S3Object,
	}

	return &jobFile
}

func NewJob(
	name string,
	jobType JobType,
	clientIP string,
	userAgent string) *Job {
	id := uuid.NewV7()

	return &Job{
		ID:        id,
		Name:      name,
		Type:      jobType,
		ClientIP:  clientIP,
		UserAgent: userAgent,
		Status:    JobStatusSubmitted,
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	}
}

func (j *Job) SetUser(user *users.User) *Job {
	j.User = user
	j.UpdatedAt = time.Now().UTC()
	return j
}

// Returns all input files associated with the job.
func (j *Job) InputFiles() []*JobFile {
	var inputs []*JobFile
	for _, f := range j.Files {
		if f.Role == FileRoleInput {
			inputs = append(inputs, f)
		}
	}

	return inputs
}

// Returns all output files associated with the job.
func (j *Job) OutputFiles() []*JobFile {
	var outputs []*JobFile
	for _, f := range j.Files {
		if f.Role == FileRoleOutput {
			outputs = append(outputs, f)
		}
	}

	return outputs
}

// Returns the creation date and time in a human-readable format.
func (j *Job) FormattedCreatedAt() string {
	if j.CreatedAt.IsZero() {
		return ""
	}

	loc := nyLoc
	if loc == nil {
		loc = time.Local
	}

	return j.CreatedAt.In(loc).Format("Jan 2, 2006 at 3:04 PM")
}

// FormattedCreatedAtTime returns the creation time in a human-readable format.
// It returns only the time of day, without the date.
func (j *Job) FormattedCreatedAtTime() string {
	if j.CreatedAt.IsZero() {
		return ""
	}

	loc := nyLoc
	if loc == nil {
		loc = time.Local
	}

	return j.CreatedAt.In(loc).Format("3:04 PM")
}

// Shallow copy of the job, including its files.
func (j *Job) Copy() *Job {
	//  *j creates a shallow copy of the job struct.
	newJob := *j
	newJob.Files = make([]*JobFile, len(j.Files))
	for i, f := range j.Files {
		// *f creates a shallow copy of the job file struct.
		newFile := *f
		newJob.Files[i] = &newFile
	}
	return &newJob
}

// ChangeStatus creates a copy of the job with the specified status.
// The original job remains unchanged.
func (j *Job) ChangeStatus(status JobStatus) *Job {
	newJob := j.Copy()
	newJob.Status = status
	return newJob
}

func (j *Job) Started() *Job {
	return j.ChangeStatus(JobStatusStarted)
}

func (j *Job) Completed() *Job {
	return j.ChangeStatus(JobStatusCompleted)
}

func (j *Job) Error() *Job {
	return j.ChangeStatus(JobStatusError)
}

func (j *Job) Dispatched() *Job {
	return j.ChangeStatus(JobStatusDispatched)
}

func (j *Job) Cancelled() *Job {
	return j.ChangeStatus(JobStatusCancelled)
}
