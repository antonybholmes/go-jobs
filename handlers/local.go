package handlers

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"time"

	"github.com/antonybholmes/go-jobs"
	sysfiles "github.com/antonybholmes/go-sys/files"
	"github.com/antonybholmes/go-sys/log"

	awsjobs "github.com/antonybholmes/go-jobs/aws"
	awsusers "github.com/antonybholmes/go-users/aws"
	userfiles "github.com/antonybholmes/go-users/files"
	"github.com/antonybholmes/go-web"

	dbjobs "github.com/antonybholmes/go-jobs/db"
	awsweb "github.com/antonybholmes/go-web/aws"
)

type (
	LocalFileJobProcessor struct {
		s3ObjectStore   *userfiles.UserFileS3ObjectStore
		s3JobStore      *awsjobs.S3JobStore
		cloudFrontStore *awsweb.CloudFrontStore
		jobDBStore      *dbjobs.PostgresJobStore
		EmailQueue      jobs.MailQueue
		prefix          string
		tmpDir          string
	}
)

// Orchestrates getting files from s3, processing them locally, and uploading results back to s3
func NewLocalFileJobProcessor(s3ObjectStore *userfiles.UserFileS3ObjectStore,
	s3JobStore *awsjobs.S3JobStore,
	jobDBStore *dbjobs.PostgresJobStore,
	cloudFrontStore *awsweb.CloudFrontStore,
	emailQueue jobs.MailQueue,
	prefix string,
	tmpDir string,

) *LocalFileJobProcessor {
	return &LocalFileJobProcessor{
		s3ObjectStore:   s3ObjectStore,
		s3JobStore:      s3JobStore,
		cloudFrontStore: cloudFrontStore,
		jobDBStore:      jobDBStore,
		EmailQueue:      emailQueue,
		prefix:          prefix,
		tmpDir:          tmpDir,
	}
}

func (p *LocalFileJobProcessor) ProcessFile(ctx context.Context, job *jobs.Job, handler JobFunc) error {
	// If we encounter an error while processing the file, send an error job to the queue.
	err := p.processFile(ctx, job, handler)
	if err != nil {
		p.sendJobError(ctx, job, err)
	}

	return err
}

func (p *LocalFileJobProcessor) processFile(ctx context.Context, job *jobs.Job, handler JobFunc) error {

	if len(job.Files) == 0 {
		log.Debug().Msgf("No files in job %s", job.ID)
		return nil
	}

	// indicate we are now running
	startedJob := job.Started()

	if err := p.jobDBStore.UpdateJobStatus(ctx, startedJob); err != nil {
		log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to send job to queue")
		return err
	}

	// Send email to notify the user that the job has been started

	if job.User != nil {
		mailItem, err := jobs.NewJobMailItem(startedJob)
		if err != nil {
			return fmt.Errorf("create mail item for job %s: %w", job.ID, err)
		}

		if err := p.EmailQueue.SendMail(ctx, mailItem); err != nil {
			return fmt.Errorf("send email for job %s: %w", job.ID, err)
		}
	}

	// Create a local directory for the job files based on the job id, user and job type
	localDir, err := MakeLocalDir(p.tmpDir, job)
	if err != nil {
		log.Debug().Str("jobId", job.ID.String()).Err(err).Msg("Failed to create local directory")
		return err
	}

	//
	// Download input files from S3 to the local directory
	//

	jobInputFiles := job.InputFiles()
	localPaths := make([]string, len(jobInputFiles))

	for i, jobFile := range jobInputFiles {
		if err := awsjobs.CheckJobFileS3Object(jobFile); err != nil {
			return fmt.Errorf("no S3 object associated with job file")
		}

		log.Debug().Msgf("file %v %v", jobFile.ID, jobFile.File.S3Object.Key)
		localPath := filepath.Join(localDir, filepath.Base(jobFile.File.S3Object.Key))

		_, err = p.s3JobStore.DownloadFile(ctx, jobFile, localPath)

		if err != nil {
			log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to download job file")
			return err
		}

		localPaths[i] = localPath
	}

	//
	// Find a job type handler and proces the local files.
	// The processor will create temp files and return the paths
	// to these.

	outputPaths, err := handler(ctx, job, jobInputFiles, localDir, localPaths)

	if err != nil {
		log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to process local file")
		return err
	}

	// Determine file sizes of each file
	// outputSizes := make([]int64, len(outputPaths))
	// for i, outputPath := range outputPaths {
	// 	stat, err := os.Stat(outputPath)
	// 	if err != nil {
	// 		log.Error().Str("jobId", job.ID).Err(err).Msg("Failed to stat output file")
	// 		return err
	// 	}
	// 	log.Debug().Str("jobId", job.ID).Str("file", outputPath).Int64("size", stat.Size()).Msg("Output file size")
	// 	outputSizes[i] = stat.Size()
	// }

	//
	// Upload the output files to S3 and create new job file entries
	//

	//outputFiles := make([]*jobs.JobFile, len(outputPaths))

	// make zip file name from the word output and the date and time
	zipFilename := fmt.Sprintf("%s_results_%s.zip", job.Type, time.Now().Format("20060102-150405"))

	zipKey, err := awsjobs.MakeS3OutputKey(job, zipFilename)
	if err != nil {
		return err
	}

	zipKey = path.Join(p.prefix, zipKey)

	// Upload the output files as a zip archive to S3
	fileSizeBytes, err := p.s3ObjectStore.S3Store.ZipAndUpload(ctx, zipKey, outputPaths)

	if err != nil {
		log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to upload zip to S3")
		return err
	}

	s3Object, err := awsusers.NewS3Object(zipKey)
	if err != nil {
		return err
	}

	userFile, err := userfiles.NewOutputUserFile(zipFilename).SetSize(fileSizeBytes).SetUser(job.User).SetS3Object(s3Object).Err()

	if err != nil {
		return err
	}

	log.Debug().Str("jobId", job.ID.String()).Str("file", zipKey).Int64("size", fileSizeBytes).Msg("Uploaded output zip to S3")

	outputFile := jobs.NewJobFile(userFile, jobs.FileRoleOutput)

	//
	// Make a new job with the output files and mark it as completed and
	// send the new job to the job queue so it can be marked as finished
	// and notify the user.
	//

	// clone the job and change its details
	completedJob := job.ChangeStatus(jobs.JobStatusCompleted)
	completedJob.Files = []*jobs.JobFile{outputFile}

	// generate presigned URL for the output file
	presignedURL, err := p.cloudFrontStore.OneHourPresignedURL(zipKey)
	if err != nil {
		log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to generate presigned URL for output file")
		return err
	}

	log.Debug().Msgf("new job %v", *completedJob)

	// if err := p.jobQueue.SendJob(ctx, newJob); err != nil {
	// 	log.Error().Str("jobId", job.ID).Err(err).Msg("Failed to send job to queue")
	// 	return err
	// }

	if err := p.jobDBStore.UpdateJobStatus(ctx, completedJob); err != nil {
		log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to send job to queue")
		return err
	}

	// Send email to notify the user that the job has been dispatched
	mailItem, err := jobs.NewJobMailItem(completedJob)
	if err != nil {
		return fmt.Errorf("create mail item for job %s: %w", job.ID, err)
	}

	mailItem.Links = map[string]web.SignedURL{
		"zip": {
			URL:       presignedURL.URL,
			Filename:  zipFilename,
			ExpiresAt: presignedURL.ExpiresAt, //.Format("Jan 2, 2006 3:04:05 PM"),
		},
	}

	if err := p.EmailQueue.SendMail(ctx, mailItem); err != nil {
		return fmt.Errorf("send email for job %s: %w", job.ID, err)
	}

	// Clean up local files if needed
	// Note that we use a systemd tmp files cron job to purge old temporary files
	// automatically so this isn't necessary to do manually here.
	//os.Remove(localPath)
	//os.Remove(outputPath)

	return nil
}

func (p *LocalFileJobProcessor) sendJobError(ctx context.Context, job *jobs.Job, err error) error {
	errorJob := job.ChangeStatus(jobs.JobStatusError)
	errorJob.ErrorMessage = err.Error()

	log.Error().Str("jobId", job.ID.String()).Str("msg", errorJob.ErrorMessage).Err(err).Msg("Job encountered an error")

	// if err := p.jobQueue.SendJob(ctx, newJob); err != nil {
	// 	log.Error().Str("jobId", job.ID).Err(err).Msg("Failed to send error job to queue")
	// 	return err
	// }

	if err := p.jobDBStore.UpdateJobStatus(ctx, errorJob); err != nil {
		log.Error().Str("jobId", job.ID.String()).Err(err).Msg("Failed to send job to queue")
		return err
	}

	return nil
}

// Make a local directory for the job's tmp files and return the path
// Path is based on job and user information.
func MakeLocalDir(tmpDir string, job *jobs.Job) (string, error) {
	path := filepath.Join(tmpDir, job.User.ID.String(), string(job.Type), job.ID.String())

	err := os.MkdirAll(path, sysfiles.FileModeOwnerFullGroupOtherReadEnter)
	if err != nil {
		return "", err
	}

	return path, nil
}

// Convert a job file to a local file path. The directory for this path
// will be automatically created if it doesn't exist.
func MakeLocalFilePath(tmpDir string, job *jobs.Job, jobFile *jobs.JobFile) (string, error) {
	if err := awsjobs.CheckJobFileS3Object(jobFile); err != nil {
		return "", err
	}

	dir, err := MakeLocalDir(tmpDir, job)
	if err != nil {
		return "", err
	}

	path := filepath.Join(dir, filepath.Base(jobFile.File.S3Object.Key))

	return path, nil
}
