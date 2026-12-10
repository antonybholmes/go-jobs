package handlers

import (
	"context"
	"fmt"

	"github.com/antonybholmes/go-jobs/local"

	dbjobs "github.com/antonybholmes/go-jobs/db"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/antonybholmes/go-jobs"
	awsjobs "github.com/antonybholmes/go-jobs/aws"
	"github.com/antonybholmes/go-sys/log"
	awsweb "github.com/antonybholmes/go-web/aws"
)

type (
	SubmitJobConsumer struct {
		sqsConsumer *awsweb.SQSConsumer
		client      *sqs.Client
		s3Store     *awsweb.S3Store
		s3JobStore  *awsjobs.S3JobStore
		runJobQueue *awsjobs.SQSJobQueue
		emailQueue  jobs.MailQueue
		dbStore     *dbjobs.PostgresJobStore
	}

	RunJobConsumer struct {
		processor   local.JobProcessor
		sqsConsumer *awsweb.SQSConsumer
	}
)

func NewSubmitJobConsumer(sqsConsumer *awsweb.SQSConsumer,
	sqsClient *sqs.Client,
	s3Store *awsweb.S3Store,
	s3JobStore *awsjobs.S3JobStore,
	dbStore *dbjobs.PostgresJobStore,
	runJobQueue *awsjobs.SQSJobQueue,
	emailQueue jobs.MailQueue,
) *SubmitJobConsumer {
	return &SubmitJobConsumer{
		sqsConsumer: sqsConsumer,
		client:      sqsClient,
		runJobQueue: runJobQueue,
		s3Store:     s3Store,
		s3JobStore:  s3JobStore,
		emailQueue:  emailQueue,
		dbStore:     dbStore,
	}
}

func (c *SubmitJobConsumer) ConsumeJobs(ctx context.Context) error {

	consumer := awsjobs.NewSQSJobConsumer(c.sqsConsumer)

	consumer.Consume(ctx, func(ctx context.Context, job *jobs.Job) error {
		// Process the job here

		log.Debug().Msgf("Processing submit job: job ID: %v, status: %v, type: %v, number of files: %v", job.ID, job.Status, job.Type, len(job.Files))

		// we must add keys to each job file and enforce their structure
		for _, file := range job.Files {
			if file.S3Object == nil {
				return fmt.Errorf("no S3 object associated with job file")
			}

			file.S3Object.Key = awsjobs.MakeS3JobFileInputKey(job, file)

			log.Debug().Msgf("Setting S3 key for job file: %v", file.S3Object.Key)
		}

		if err := c.dbStore.InsertJob(ctx, job); err != nil {
			return err
		}

		// Send a submitted email
		// mailItem := jobs.NewJobMailItem(job)
		// if err := c.emailQueue.SendMail(ctx, mailItem); err != nil {
		// 	return fmt.Errorf("send email for job %s: %w", job.ID, err)
		// }

		return nil

	})

	return nil
}

func NewRunJobConsumer(
	sqsConsumer *awsweb.SQSConsumer,
	processor local.JobProcessor,
) *RunJobConsumer {
	return &RunJobConsumer{
		processor:   processor,
		sqsConsumer: sqsConsumer,
	}
}

func (c *RunJobConsumer) ConsumeJobs(ctx context.Context, handler local.JobFunc) error {

	consumer := awsjobs.NewSQSJobConsumer(c.sqsConsumer)

	consumer.Consume(ctx, func(ctx context.Context, job *jobs.Job) error {
		// Process the job here

		log.Debug().Msgf("Processing job: job ID: %v, status: %v, type: %v", job.ID, job.Status, job.Type)

		return c.processor.ProcessFile(ctx, job, handler)
	})

	return nil
}
