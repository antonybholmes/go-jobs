package jobs

import (
	"context"
	"io"
	"time"
	"uuid"

	sysfiles "github.com/antonybholmes/go-sys/files"
)

type (
	JobType          string
	JobStatus        string
	FileRole         string
	JobQueueItemType string

	JobUser struct {
		// Unique identifier for the user.
		ID string `json:"id"`
		// Email address of the user.
		Email string `json:"email"`
		// Name of the user. If not provided, email will be used as the display name.
		Name string `json:"name,omitempty"`
	}

	JobFile struct {
		CreatedAt time.Time     `json:"createdAt"`
		UpdatedAt time.Time     `json:"updatedAt"`
		Content   io.ReadSeeker `json:"-"`
		ID        string        `json:"id"`
		Role      FileRole      `json:"role,omitempty"`
		// Keys are stripped from public job representations.
		ObjectKey   string `json:"objectKey,omitempty"`
		Filename    string `json:"filename"`
		ContentType string `json:"contentType"`
		SizeBytes   int64  `json:"bytes"`
	}

	// Job represents a unit of work to be processed.
	Job struct {
		User        *JobUser `json:"user"`
		ID          string   `json:"id"`
		Name        string   `json:"name,omitempty"`
		Type        JobType  `json:"type,omitempty"`
		Description string   `json:"description,omitempty"`
		Message     string   `json:"message,omitempty"`

		// The S3 bucket where job files are stored.
		// This is not exposed in the JSON representation since users
		// do not need to see the underlying storage details.
		Bucket    string     `json:"bucket,omitempty"`
		Status    JobStatus  `json:"status,omitempty"`
		CreatedAt time.Time  `json:"createdAt"`
		UpdatedAt time.Time  `json:"updatedAt"`
		Files     []*JobFile `json:"files,omitempty"`
	}

	// MailQueue defines the interface for sending mail items to a queue
	JobQueue interface {
		SendJob(ctx context.Context, job *Job) error
	}

	JobStore interface {
		CreateJob(ctx context.Context, job Job) error
	}

	ObjectStore interface {
		Upload(ctx context.Context, job *Job) error
	}

	Payload struct {
		DataType string `json:"dataType"`
		Data     string `json:"data"`
	}
)

const (
	JobTypeCrispr JobType = "crispr"
	JobTypeTest   JobType = "test"

	FileRoleInput  FileRole = "input"
	FileRoleOutput FileRole = "output"

	JobStatusSubmitted JobStatus = "submitted"
	//JobStatusQueued     JobStatus = "queued"
	JobStatusDispatched JobStatus = "dispatched"
	JobStatusRunning    JobStatus = "running"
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

// Sanitize removes sensitive information from the job file, making it safe for public exposure.
func (f *JobFile) Sanitize() *JobFile {
	f.ObjectKey = ""
	return f
}

func NewJobFile(fileType FileRole, key, filename string, size int64, content io.ReadSeeker) *JobFile {
	id := uuid.NewV7()

	contentType := sysfiles.DetectContentType(key)

	file := JobFile{
		ID:          id.String(),
		Role:        fileType,
		ObjectKey:   key,
		Filename:    filename,
		ContentType: contentType,
		SizeBytes:   size,
		CreatedAt:   time.Now().UTC(),
		UpdatedAt:   time.Now().UTC(),
		Content:     content,
	}

	return &file
}

func NewJob(name string, user *JobUser, jobType JobType, bucket string) *Job {
	id := uuid.NewV7()

	return &Job{
		ID:        id.String(),
		Name:      name,
		User:      user,
		Bucket:    bucket,
		Type:      jobType,
		Status:    JobStatusSubmitted,
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	}
}

// InputFiles returns all input files associated with the job.
func (j *Job) InputFiles() []*JobFile {
	var inputs []*JobFile
	for _, f := range j.Files {
		if f.Role == FileRoleInput {
			inputs = append(inputs, f)
		}
	}

	return inputs
}

func (j *Job) OutputFiles() []*JobFile {
	var outputs []*JobFile
	for _, f := range j.Files {
		if f.Role == FileRoleOutput {
			outputs = append(outputs, f)
		}
	}

	return outputs
}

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

// Sanitize removes sensitive information from the job, making it safe for public exposure.
// Operates in-place on the job and its files.
func (j *Job) Sanitize() *Job {
	j.Bucket = ""

	for _, f := range j.Files {
		f.Sanitize()
	}

	return j
}

// ChangeStatus creates a copy of the job with the specified status.
// The original job remains unchanged.
func (j *Job) ChangeStatus(status JobStatus) *Job {
	newJob := j.Copy()
	newJob.Status = status
	return newJob
}

func (j *Job) Running() *Job {
	return j.ChangeStatus(JobStatusRunning)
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
