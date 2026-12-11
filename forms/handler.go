package forms

import (
	"errors"

	"github.com/antonybholmes/go-jobs"
	"github.com/antonybholmes/go-jobs/aws"
	awsjobs "github.com/antonybholmes/go-jobs/aws"
	"github.com/antonybholmes/go-sys/log"
	awsusers "github.com/antonybholmes/go-users/aws"
	userfiles "github.com/antonybholmes/go-users/files"
	"github.com/antonybholmes/go-users/middleware"
	"github.com/antonybholmes/go-users/token"
	"github.com/antonybholmes/go-web"
	awsweb "github.com/antonybholmes/go-web/aws"
	webforms "github.com/antonybholmes/go-web/forms"
	"github.com/gin-gonic/gin"
)

type (
	// SubmitHandler handles the submission of jobs, including validating metadata,
	// uploading files to the object store, and sending jobs to the job queue.
	SubmitHandler struct {
		jobQueue   jobs.JobQueue
		S3JobStore *aws.S3JobStore
		form       *webforms.FormParser
		bucket     *awsweb.S3Bucket
		jobType    jobs.JobType
	}
)

func NewSubmitJobHandler(jobType jobs.JobType,
	jobQueue jobs.JobQueue,
	s3JobStore *aws.S3JobStore,
	bucket *awsweb.S3Bucket,
	maxBody int64) *SubmitHandler {
	return &SubmitHandler{
		jobType:    jobType,
		jobQueue:   jobQueue,
		S3JobStore: s3JobStore,
		bucket:     bucket,
		form:       webforms.NewFormParser().SetMaxBody(maxBody),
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

	jobUser, err := token.BasicUserFromJwtUser(jwtUser)
	if err != nil {
		return nil, err
	}

	job := jobs.NewJob(
		name,
		h.jobType,
		c.ClientIP(),
		c.Request.UserAgent(),
		jobUser)

	//files := make([]*jobs.JobFile, 0, 10)

	for _, formFile := range formFiles {
		key := awsjobs.MakeS3InputKey(job, formFile.Filename)

		log.Debug().Msgf("uploading file to job: job_id=%s filename=%s key=%s",
			job.ID, formFile.Filename, key)

		// Create an s3Object with no bucket. Bucket is attached later by the job store.
		s3Object, err := awsusers.NewS3Object(key)
		if err != nil {
			return nil, err
		}

		userFile, err := userfiles.NewUserFileFromReader(jobUser,
			formFile.Filename,
			formFile.Size,
			userfiles.FileOriginUpload,
			s3Object,
			formFile.Content)
		if err != nil {
			return nil, err
		}

		jobFile := jobs.NewJobFile(
			userFile,
			jobs.FileRoleInput,
		)

		log.Debug().Msgf("adding file to job: job_id=%s filename=%v",
			job.ID, jobFile.File)

		// add file to job
		job.Files = append(job.Files, jobFile)
		//files = append(files, jobFile)
	}

	// Store the job files in S3.
	if err := h.S3JobStore.UploadJobFiles(c.Request.Context(), job); err != nil {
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
	job = job.Copy()

	web.MakeDataResp(c, string(h.jobType)+" job submitted", job)
}
