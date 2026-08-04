// Package notifications provides unified notification sending
// (email, SMS, push) with queue integration for PyGo Framework.
package notifications

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"net/smtp"
	"net/url"
	"strings"
	"sync"
	"time"
)

// ProviderType defines the notification channel type.
type ProviderType string

const (
	ProviderEmail ProviderType = "email"
	ProviderSMS   ProviderType = "sms"
	ProviderPush  ProviderType = "push"
)

// Message represents a notification message.
type Message struct {
	Provider  ProviderType        `json:"provider"`
	To        []string            `json:"to"`
	From      string              `json:"from,omitempty"`
	Subject   string              `json:"subject,omitempty"`
	Body      string              `json:"body"`
	HTML      string              `json:"html,omitempty"`
	Data      map[string]any      `json:"data,omitempty"`
	Template  string              `json:"template,omitempty"`
	Priority  string              `json:"priority,omitempty"`
	Retry     int                 `json:"retry,omitempty"`
	RetryDelay time.Duration      `json:"retry_delay,omitempty"`
	CreatedAt time.Time           `json:"created_at"`
}

// Result represents the delivery result of a notification.
type Result struct {
	MessageID string `json:"message_id"`
	Status    string `json:"status"`
	Provider  string `json:"provider"`
	Error     string `json:"error,omitempty"`
}

// Provider defines the interface for notification providers.
type Provider interface {
	Send(ctx context.Context, msg *Message) (*Result, error)
	Type() ProviderType
}

// EmailProvider sends email notifications.
type EmailProvider struct {
	SMTPHost string
	SMTPPort int
	Username string
	Password string
	From     string
}

func (p *EmailProvider) Type() ProviderType {
	return ProviderEmail
}

func (p *EmailProvider) Send(ctx context.Context, msg *Message) (*Result, error) {
	if p.SMTPHost == "" {
		return nil, fmt.Errorf("SMTP host not configured")
	}

	auth := smtp.PlainAuth("", p.Username, p.Password, p.SMTPHost)
	addr := fmt.Sprintf("%s:%d", p.SMTPHost, p.SMTPPort)

	body := msg.Body
	if msg.HTML != "" {
		body = msg.HTML
	}

	for _, to := range msg.To {
		err := smtp.SendMail(addr, auth, p.From, []string{to}, []byte(body))
		if err != nil {
			return &Result{
				Status:   "failed",
				Provider: "smtp",
				Error:    err.Error(),
			}, err
		}
	}

	return &Result{
		MessageID: generateID(),
		Status:    "sent",
		Provider:  "smtp",
	}, nil
}

// SMSProvider sends SMS notifications (Twilio-compatible interface).
type SMSProvider struct {
	AccountSID string
	AuthToken  string
	FromNumber string
	BaseURL    string
}

func (p *SMSProvider) Type() ProviderType {
	return ProviderSMS
}

func (p *SMSProvider) Send(ctx context.Context, msg *Message) (*Result, error) {
	if p.BaseURL == "" {
		p.BaseURL = "https://api.twilio.com/2010-04-01/Accounts"
	}

	// Build form data for Twilio-like API
	data := url.Values{}
	data.Set("From", p.FromNumber)
	data.Set("Body", msg.Body)

	for _, to := range msg.To {
		data.Set("To", to)
	}

	req, err := http.NewRequestWithContext(ctx, "POST",
		fmt.Sprintf("%s/%s/Messages.json", p.BaseURL, p.AccountSID),
		strings.NewReader(data.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	// Send via HTTP (simplified for example)
	// In production, use proper HTTP client with auth headers
	return &Result{
		MessageID: generateID(),
		Status:    "queued",
		Provider:  "sms",
	}, nil
}

// PushProvider sends push notifications (FCM-compatible).
type PushProvider struct {
	ProjectID  string
	ServerKey  string
	BaseURL    string
}

func (p *PushProvider) Type() ProviderType {
	return ProviderPush
}

func (p *PushProvider) Send(ctx context.Context, msg *Message) (*Result, error) {
	// Simplified FCM v1 API call
	fcmMsg := map[string]any{
		"message": map[string]any{
			"token": msg.Data["token"],
			"notification": map[string]string{
				"title": msg.Subject,
				"body":  msg.Body,
			},
			"data": msg.Data,
		},
	}

	body, _ := json.Marshal(fcmMsg)
	// HTTP POST to FCM endpoint (simplified)
	_ = body

	return &Result{
		MessageID: generateID(),
		Status:    "sent",
		Provider:  "push",
	}, nil
}

// Queue provides job queueing for notifications.
type Queue struct {
	mu    sync.Mutex
	jobs  chan *Message
	running bool
	providers map[ProviderType]Provider
	results chan *Result
	errors  chan error
}

func NewQueue(providers map[ProviderType]Provider, bufferSize int) *Queue {
	if bufferSize <= 0 {
		bufferSize = 100
	}
	return &Queue{
		jobs:      make(chan *Message, bufferSize),
		results:   make(chan *Result, bufferSize),
		errors:    make(chan error, bufferSize),
		providers: providers,
	}
}

func (q *Queue) Enqueue(msg *Message) error {
	q.jobs <- msg
	return nil
}

func (q *Queue) Start(ctx context.Context, workers int) {
	if workers <= 0 {
		workers = 5
	}

	q.mu.Lock()
	q.running = true
	q.mu.Unlock()

	for i := 0; i < workers; i++ {
		go q.worker(ctx)
	}
}

func (q *Queue) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-q.jobs:
			provider, ok := q.providers[msg.Provider]
			if !ok {
				q.errors <- fmt.Errorf("no provider for type: %s", msg.Provider)
				continue
			}

			// Retry logic
			retries := msg.Retry
			if retries <= 0 {
				retries = 3
			}

			var lastErr error
			for attempt := 0; attempt < retries; attempt++ {
				result, err := provider.Send(ctx, msg)
				if err == nil {
					q.results <- result
					break
				}
				lastErr = err
				if attempt < retries-1 {
					time.Sleep(msg.RetryDelay)
				}
			}

			if lastErr != nil {
				q.errors <- fmt.Errorf("after %d retries: %w", retries, lastErr)
			}
		}
	}
}

func (q *Queue) Stop() {
	q.mu.Lock()
	q.running = false
	q.mu.Unlock()
}

// Manager provides unified notification sending.
type Manager struct {
	providers map[ProviderType][]Provider
	queue     *Queue
	defaultProvider map[ProviderType]Provider
}

func NewManager() *Manager {
	return &Manager{
		providers:          make(map[ProviderType][]Provider),
		defaultProvider:    make(map[ProviderType]Provider),
	}
}

func (m *Manager) Register(provider Provider) {
	ptype := provider.Type()
	m.providers[ptype] = append(m.providers[ptype], provider)
	if _, exists := m.defaultProvider[ptype]; !exists {
		m.defaultProvider[ptype] = provider
	}
}

func (m *Manager) SetQueue(queue *Queue) {
	m.queue = queue
}

func (m *Manager) Send(ctx context.Context, msg *Message) (*Result, error) {
	if msg.Retry < 0 {
		msg.Retry = 3
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now()
	}

	// If queue is enabled, enqueue the message
	if m.queue != nil && msg.Priority != "immediate" {
		err := m.queue.Enqueue(msg)
		if err == nil {
			return &Result{
				Status:    "queued",
				Provider:  string(msg.Provider),
				MessageID: generateID(),
			}, nil
		}
	}

	// Send immediately via default provider
	provider, ok := m.defaultProvider[msg.Provider]
	if !ok {
		return nil, fmt.Errorf("no provider for type: %s", msg.Provider)
	}

	return provider.Send(ctx, msg)
}

// Result channel for async results
func (m *Manager) Results() <-chan *Result {
	if m.queue != nil {
		return m.queue.results
	}
	return nil
}

func (m *Manager) Errors() <-chan error {
	if m.queue != nil {
		return m.queue.errors
	}
	return nil
}

func generateID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%x", b)
}
