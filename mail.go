package jobs

import (
	"context"
	"time"
)

type (
	DownloadLink struct {
		ExpiresAt time.Time `json:"expires_at"`
		URL       string    `json:"url"`
		Filename  string    `json:"filename,omitempty"`
	}

	// Item send on the mail queue to generate emails.
	// It is defined in jobs because one of its functions
	// is handling jobs, but it is a general-purpose mail queue
	// for all email types the system can send. The actual
	// sending logic is implemented in the go-mail package.
	// This was the only way to fix a circular dependency
	// where mail needs to reference jobs,
	// and jobs needs to reference mail.
	MailQueueItem struct {
		Payload *Payload `json:"payload,omitempty"`
		Job     *Job     `json:"job,omitempty"`
		// Name of the user, if applicable.
		UserID    string       `json:"userId,omitempty"`
		Name      string       `json:"name,omitempty"`
		To        string       `json:"to"`
		From      string       `json:"from"`
		EmailType EmailType    `json:"type"`
		TTL       string       `json:"ttl,omitempty"`
		Link      DownloadLink `json:"link"`
		Mode      string       `json:"mode,omitempty"`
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

// FormattedExpiresAt returns the expiration time in a human-readable format.
// It returns an empty string if no expiration time is set.
func (d DownloadLink) FormattedExpiresAt() string {
	if d.ExpiresAt.IsZero() {
		return ""
	}
	return d.ExpiresAt.Format("Jan 2, 2006 at 3:04 PM")
}

// FormattedExpiresAtTime returns the expiration time in a human-readable format.
// It returns only the time of day, without the date.
func (d DownloadLink) FormattedExpiresAtTime() string {
	if d.ExpiresAt.IsZero() {
		return ""
	}
	return d.ExpiresAt.Format("3:04 PM")
}

func NewJobMailItem(job *Job) *MailQueueItem {
	return &MailQueueItem{
		UserID:    job.User.ID,
		Job:       job,
		To:        job.User.Email,
		EmailType: EmailTypeJob,
	}
}
