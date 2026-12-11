package forms

import (
	"path"

	"github.com/antonybholmes/go-jobs"
	dbjobs "github.com/antonybholmes/go-jobs/db"
	"github.com/antonybholmes/go-jobs/handlers"
	"github.com/antonybholmes/go-sys/log"
	userfiles "github.com/antonybholmes/go-users/files"
	webforms "github.com/antonybholmes/go-web/forms"
	"github.com/gin-gonic/gin"
)

type (
	// SubmitHandler handles the submission of jobs, including validating metadata,
	// uploading files to the object store, and sending jobs to the job queue.
	InMemorySubmitHandler struct {
		form        *webforms.FormParser
		jobType     jobs.JobType
		contentType string
		dbStore     *dbjobs.PostgresJobStore
	}
)

func NewInMemorySubmitJobHandler(jobType jobs.JobType,
	dbStore *dbjobs.PostgresJobStore,
	maxBody int64,

) *InMemorySubmitHandler {
	return &InMemorySubmitHandler{
		jobType:     jobType,
		dbStore:     dbStore,
		contentType: "application/json",
		form:        webforms.NewFormParser().SetMaxBody(maxBody),
	}
}

func (h *InMemorySubmitHandler) ContentType() string {
	return h.contentType
}

func (h *InMemorySubmitHandler) SetContentType(contentType string) *InMemorySubmitHandler {
	h.contentType = contentType

	return h
}

func (h *InMemorySubmitHandler) SubmitJob(c *gin.Context, jobFunc handlers.JobFunc) error {

	formFiles, err := h.form.GetFormFiles(c, "file")

	if err != nil {
		return err
	}

	// Close opened files and remove multipart temporary files.
	cleanup := func() {
		for _, formFile := range formFiles {
			_ = formFile.Close()
		}
	}

	// defer cleanup to ensure files are closed on all return paths.
	defer cleanup()

	job := jobs.NewJob(
		path.Base(formFiles[0].Filename),
		h.jobType,
		c.ClientIP(),
		c.Request.UserAgent(), nil)

	for _, formFile := range formFiles {

		userFile, err := userfiles.NewUserTempFileFromReader(
			formFile.Filename,
			formFile.Size,
			formFile.Content)

		if err != nil {
			return err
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

	if err := h.dbStore.UpdateJobStatus(c.Request.Context(), job); err != nil {
		log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to send job to queue")
		return err
	}

	outputPaths, err := jobFunc(c.Request.Context(), job, job.InputFiles(), "", nil)

	if err != nil {
		log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to process local file")
		return err
	}

	outputPath := outputPaths[0]
	filename := path.Base(outputPath)

	userFile, err := userfiles.NewUserTempFile(filename, h.contentType)
	if err != nil {
		return err
	}

	outputFile := jobs.NewJobFile(userFile, jobs.FileRoleOutput)

	//
	// Make a new job with the output files and mark it as completed and
	// send the new job to the job queue so it can be marked as finished
	// and notify the user.
	//

	// clone the job and change its details
	completedJob := job.ChangeStatus(jobs.JobStatusCompleted)
	completedJob.Files = []*jobs.JobFile{outputFile}

	if err := h.dbStore.UpdateJobStatus(c.Request.Context(), completedJob); err != nil {
		log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to send job to queue")
		return err
	}

	// Send email to notify the user that the job has been dispatched
	// mailItem = jobs.NewJobMailItem(completedJob)

	// mailItem.Links = map[string]web.SignedURL{
	// 	"zip": {
	// 		URL:       presignedURL.URL,
	// 		Filename:  zipFilename,
	// 		ExpiresAt: presignedURL.ExpiresAt, //.Format("Jan 2, 2006 3:04:05 PM"),
	// 	},
	// }

	// if err := p.EmailQueue.SendMail(ctx, mailItem); err != nil {
	// 	return fmt.Errorf("send email for job %s: %w", job.ID, err)
	// }

	// Clean up local files if needed
	// Note that we use a systemd tmp files cron job to purge old temporary files
	// automatically so this isn't necessary to do manually here.
	//os.Remove(localPath)
	//os.Remove(outputPath)

	return nil
}
