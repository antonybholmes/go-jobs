package handlers

import (
	"context"
	"fmt"
	"path"

	"github.com/antonybholmes/go-jobs"
	"github.com/antonybholmes/go-sys/log"

	userfiles "github.com/antonybholmes/go-users/files"

	dbjobs "github.com/antonybholmes/go-jobs/db"
)

type (
	InMemoryJobProcessor struct {
		dbStore    *dbjobs.PostgresJobStore
		EmailQueue jobs.MailQueue
	}
)

// For short in memory processing of jobs.
func NewInMemoryJobProcessor(
	dbStore *dbjobs.PostgresJobStore,
	emailQueue jobs.MailQueue,

) *InMemoryJobProcessor {
	return &InMemoryJobProcessor{
		dbStore:    dbStore,
		EmailQueue: emailQueue,
	}
}

func (p *InMemoryJobProcessor) ProcessFile(ctx context.Context, job *jobs.Job, handler JobFunc) error {
	// If we encounter an error while processing the file, send an error job to the queue.
	err := p.processFile(ctx, job, handler)
	if err != nil {
		p.sendJobError(ctx, job, err)
	}

	return err
}

func (p *InMemoryJobProcessor) processFile(ctx context.Context, job *jobs.Job, handler JobFunc) error {

	if len(job.Files) == 0 {
		log.Debug().Msgf("No files in job %s", job.ID)
		return nil
	}

	if job.User != nil {
		// Send email to notify the user that the job has been started
		mailItem := jobs.NewJobMailItem(job.Started())

		if err := p.EmailQueue.SendMail(ctx, mailItem); err != nil {
			return fmt.Errorf("send email for job %s: %w", job.ID, err)
		}
	}

	jobInputFiles := job.InputFiles()

	//
	// Find a job type handler and proces the local files.
	// The processor will create temp files and return the paths
	// to these.

	outputPaths, err := handler(ctx, job, jobInputFiles, "", nil)

	if err != nil {
		log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to process local file")
		return err
	}

	outputPath := outputPaths[0]
	filename := path.Base(outputPath)

	userFile, err := userfiles.NewUserTempFile(filename, "application/json")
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

	if err := p.dbStore.UpdateJobStatus(ctx, completedJob); err != nil {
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

func (p *InMemoryJobProcessor) sendJobError(ctx context.Context, job *jobs.Job, err error) error {
	errorJob := job.ChangeStatus(jobs.JobStatusError)
	errorJob.Message = err.Error()

	// if err := p.jobQueue.SendJob(ctx, newJob); err != nil {
	// 	log.Error().Str("jobId", job.ID).Err(err).Msg("Failed to send error job to queue")
	// 	return err
	// }

	if err := p.dbStore.UpdateJobStatus(ctx, errorJob); err != nil {
		log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to send job to queue")
		return err
	}

	log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Sending error job to queue")

	return nil
}
