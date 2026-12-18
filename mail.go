package jobs

import (
	"context"
	"errors"
	"uuid"

	"github.com/antonybholmes/go-web"
	webforms "github.com/antonybholmes/go-web/forms"
)

type (

	// Item send on the mail queue to generate emails.
	// It is defined in jobs because one of its functions
	// is handling jobs, but it is a general-purpose mail queue
	// for all email types the system can send. The actual
	// sending logic is implemented in the go-mail package.
	// This was the only way to fix a circular dependency
	// where mail needs to reference jobs,
	// and jobs needs to reference mail.
	MailQueueItem struct {
		Payload   *Payload                 `json:"payload,omitempty"`
		Job       *Job                     `json:"job,omitempty"`
		Links     map[string]web.SignedURL `json:"links,omitempty"`
		Name      string                   `json:"name,omitempty"`
		To        *webforms.EmailAddress   `json:"to"`
		From      *webforms.EmailAddress   `json:"from"`
		EmailType EmailType                `json:"type"`
		TTL       string                   `json:"ttl,omitempty"`
		Mode      string                   `json:"mode,omitempty"`
		UserID    uuid.UUID                `json:"userId,omitempty"`
	}

	// MailQueue defines the interface for sending mail items to a queue
	// This is implemented concretely in the go-mail package.
	MailQueue interface {
		SendMail(ctx context.Context, mail *MailQueueItem) error
	}

	EmailType string
)

const (
	EmailTypeJob EmailType = "job"
)

func NewJobMailItem(job *Job) (*MailQueueItem, error) {
	if job.User == nil {
		return nil, errors.New("job has no user")
	}

	return &MailQueueItem{
		UserID:    job.User.ID,
		Job:       job,
		To:        job.User.Email,
		EmailType: EmailTypeJob,
	}, nil
}
