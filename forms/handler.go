package forms

import (
	"errors"

	"github.com/antonybholmes/go-jobs"
	"github.com/antonybholmes/go-jobs/aws"
	awsjobs "github.com/antonybholmes/go-jobs/aws"
	"github.com/antonybholmes/go-sys/log"
	"github.com/antonybholmes/go-users/middleware"
	"github.com/antonybholmes/go-users/token"
	"github.com/antonybholmes/go-web"
	webforms "github.com/antonybholmes/go-web/forms"
	"github.com/gin-gonic/gin"
)

type (
	// SubmitHandler handles the submission of jobs, including validating metadata,
	// uploading files to the object store, and sending jobs to the job queue.
	SubmitHandler struct {
		jobQueue    jobs.JobQueue
		objectStore *aws.S3JobStore
		form        *webforms.FormParser
		jobType     jobs.JobType
		bucket      string
	}
)

func NewSubmitJobHandler(jobType jobs.JobType,
	jobQueue jobs.JobQueue,
	objectStore *aws.S3JobStore,
	bucket string,
	maxBody int64) *SubmitHandler {
	return &SubmitHandler{
		jobType:     jobType,
		jobQueue:    jobQueue,
		objectStore: objectStore,
		bucket:      bucket,
		form:        webforms.NewFormParser().SetMaxBody(maxBody),
	}
}

func (h *SubmitHandler) SubmitJob(c *gin.Context) (*jobs.Job, error) {
	jwtUser, err := middleware.GetJwtUser(c)

	if err != nil {
		c.Error(err)
		return nil, err
	}

	name, err := h.form.Field(c, "name")

	if err != nil {
		return nil, err
	}

	name, err = web.ValidParam(name)
	if err != nil {
		return nil, err
	}

	formFiles, err := h.form.GetFormFiles(c, "file")

	if err != nil {
		return nil, err
	}

	// Close opened files and remove multipart temporary files.
	cleanup := func() {
		for _, formFile := range formFiles {
			_ = formFile.Close()
		}
	}

	// defer cleanup to ensure files are closed on all return paths.
	defer cleanup()

	//id := uuid.NewV7()

	// job := jobs.Job{
	// 	ID:   id.String(),
	// 	Type: h.jobType,
	// 	User: jobs.JobUser{
	// 		ID:    userID,
	// 		Email: user.Email,
	// 	},
	// 	Status:    jobs.JobStatusSubmitted,
	// 	CreatedAt: time.Now().UTC(),
	// 	UpdatedAt: time.Now().UTC(),
	// }

	jobUser := token.BasicUserFromJwtUser(jwtUser)

	job := jobs.NewJob(name, jobUser, h.jobType, h.bucket)

	//files := make([]*jobs.JobFile, 0, 10)

	for _, formFile := range formFiles {
		key := awsjobs.MakeS3InputKey(job, formFile.Filename)
		object := h.objectStore.S3ObjectStore.NewS3Object(key, formFile.Filename, jobUser, formFile.Size, nil)

		jobFile := jobs.NewJobFile(
			jobs.FileRoleInput,
			object,
		)

		// add file to job
		job.Files = append(job.Files, jobFile)
		//files = append(files, jobFile)
	}

	// Store
	if err := h.objectStore.Upload(c.Request.Context(), job); err != nil {
		log.Error().Msgf("upload job file: job_id=%s error=%v", job.ID, err)

		// The upload failed, so remove any partially uploaded objects.
		cleanup()
		return nil, errors.New("file upload failed")
	}

	log.Debug().Msgf("sending job of type %s", job.Type)

	// Send the job to the queue
	if err := h.jobQueue.SendJob(c.Request.Context(), job); err != nil {
		log.Error().Msgf("send job to queue: job_id=%s error=%v", job.ID, err)
		cleanup()
		return nil, errors.New("could not send job to queue")
	}

	// if err := h.jobStore.CreateJob(c.Request.Context(), j); err != nil {
	// 	// A failed commit can have an unknown outcome, so deleting the object here
	// 	// could destroy a successfully committed job's input.
	// 	log.Error().Msgf("persist uploaded job; object may need reconciliation: job_id=%s bucket=%s key=%s error=%v", j.ID, j.Bucket, j.Key, err)
	// 	web.InternalErrorResp(c, errors.New("could not persist job"))
	// 	return
	// }

	return job, nil
}

// Gin version of SubmitJob which can be used as a Gin route handler.
func (h *SubmitHandler) SubmitJobHandler(c *gin.Context) {
	job, err := h.SubmitJob(c)

	if err != nil {
		c.Error(err)
		c.Abort()
		return
	}

	// Sanitize the job before sending it in the response to strip
	// sensitive information such as S3 bucket details and object keys.
	// To be safe, we create a copy of the job in case the original is used elsewhere.
	job = job.Copy().Sanitize()

	web.MakeDataResp(c, string(h.jobType)+" job submitted", job)
}
