package db

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/antonybholmes/go-jobs"
)

type (
	PostgresSubmitStore struct {
		PostgresStore *PostgresJobStore
		EmailQueue    jobs.MailQueue
	}
)

func NewPostgresSubmitStore(postgresStore *PostgresJobStore, emailQueue jobs.MailQueue) *PostgresSubmitStore {
	return &PostgresSubmitStore{
		PostgresStore: postgresStore,
		EmailQueue:    emailQueue,
	}
}

func (s *PostgresSubmitStore) Submit(ctx context.Context, job *jobs.Job) error {

	err := s.PostgresStore.InsertJob(ctx, job) //.Copy())

	if err != nil {
		return fmt.Errorf("insert job: %w", err)
	}

	//mailItem := jobs.NewJobMailItem(job)
	//return s.EmailQueue.SendMail(ctx, mailItem)
	return nil
}
