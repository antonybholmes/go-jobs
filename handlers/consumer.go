package handlers

import (
	"context"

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
		jobDBStore  *dbjobs.PostgresJobStore
	}

	RunJobConsumer struct {
		processor   JobProcessor
		sqsConsumer *awsweb.SQSConsumer
	}
)

// NewSubmitJobConsumer creates a new instance of SubmitJobConsumer with the provided dependencies.
func NewSubmitJobConsumer(sqsConsumer *awsweb.SQSConsumer,
	sqsClient *sqs.Client,
	s3Store *awsweb.S3Store,
	s3JobStore *awsjobs.S3JobStore,
	jobDBStore *dbjobs.PostgresJobStore,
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
		jobDBStore:  jobDBStore,
	}
}

func (c *SubmitJobConsumer) ConsumeJobs(ctx context.Context) error {

	consumer := awsjobs.NewSQSJobConsumer(c.sqsConsumer)

	consumer.Consume(ctx, func(ctx context.Context, job *jobs.Job) error {
		// Process the job here

		if err := c.jobDBStore.UpdateJobStatus(ctx, job); err != nil {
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
	processor JobProcessor,
) *RunJobConsumer {
	return &RunJobConsumer{
		processor:   processor,
		sqsConsumer: sqsConsumer,
	}
}

func (c *RunJobConsumer) ConsumeJobs(ctx context.Context, handler JobFunc) error {

	consumer := awsjobs.NewSQSJobConsumer(c.sqsConsumer)

	consumer.Consume(ctx, func(ctx context.Context, job *jobs.Job) error {
		// Process the job here

		log.Debug().Msgf("Processing job: job ID: %v, status: %v, type: %v", job.ID, job.Status, job.Type)
		log.Debug().Msgf("Processing job files: %v, length: %v", job.Files, len(job.Files))
		return c.processor.ProcessFile(ctx, job, handler)
	})

	return nil
}
