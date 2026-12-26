package maat

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"iter"
	"strings"
	"time"

	"connectrpc.com/connect"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
)

// Webhooks 管理项目级 Durable Outbox Webhook 订阅与投递记录（P2-S2）。
type Webhooks struct{ c *Client }

// WebhookDeliveryStatus 是 Webhook 投递任务的状态。
type WebhookDeliveryStatus string

// Webhook 投递状态常量。
const (
	WebhookDeliveryPending    WebhookDeliveryStatus = "pending"
	WebhookDeliveryDelivered  WebhookDeliveryStatus = "delivered"
	WebhookDeliveryDeadLetter WebhookDeliveryStatus = "dead_letter"
)

// Webhook 是项目级 Webhook 订阅（不含签名密钥）。
type Webhook struct {
	ID         string
	ProjectID  string
	Name       string
	URL        string
	EventTypes []string
	Enabled    bool
	CreatedBy  string
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

func webhookOf(p *maatv1.Webhook) *Webhook {
	return &Webhook{
		ID:         p.GetId(),
		ProjectID:  p.GetProjectId(),
		Name:       p.GetName(),
		URL:        p.GetUrl(),
		EventTypes: append([]string(nil), p.GetEventTypes()...),
		Enabled:    p.GetEnabled(),
		CreatedBy:  p.GetCreatedBy(),
		CreatedAt:  p.GetCreatedAt().AsTime(),
		UpdatedAt:  p.GetUpdatedAt().AsTime(),
	}
}

// WebhookDelivery 是某条事件向指定 Webhook 的投递状态记录。
type WebhookDelivery struct {
	ID             string
	WebhookID      string
	ProjectID      string
	EventID        uint64
	Status         WebhookDeliveryStatus
	Attempts       uint32
	NextAttemptAt  time.Time
	LastStatusCode int32
	LastError      string
	DeliveredAt    *time.Time
	CreatedAt      time.Time
}

func webhookDeliveryOf(p *maatv1.WebhookDelivery) *WebhookDelivery {
	out := &WebhookDelivery{
		ID:             p.GetId(),
		WebhookID:      p.GetWebhookId(),
		ProjectID:      p.GetProjectId(),
		EventID:        p.GetEventId(),
		Status:         enumOf[WebhookDeliveryStatus](p.GetStatus(), "WEBHOOK_DELIVERY_STATUS_"),
		Attempts:       p.GetAttempts(),
		NextAttemptAt:  p.GetNextAttemptAt().AsTime(),
		LastStatusCode: p.GetLastStatusCode(),
		LastError:      p.GetLastError(),
		CreatedAt:      p.GetCreatedAt().AsTime(),
	}
	if p.GetDeliveredAt() != nil {
		t := p.GetDeliveredAt().AsTime()
		out.DeliveredAt = &t
	}
	return out
}

// CreateWebhookParams 是创建 Webhook 订阅的参数。
type CreateWebhookParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID string
	Name      string
	URL       string
	// SigningSecret 可选；为空时由平台自动生成并在 CreatedWebhook.SigningSecret 中一次性返回。
	SigningSecret string
	// EventTypes 为空时订阅全部生命周期事件。
	EventTypes []string
	// Enabled 为 nil 时默认为 true。
	Enabled *bool
}

// CreatedWebhook 是创建 Webhook 的返回结果；SigningSecret 仅在创建时返回一次。
type CreatedWebhook struct {
	Webhook       *Webhook
	SigningSecret string
}

// Create 创建项目级 Webhook 订阅。
func (ws *Webhooks) Create(ctx context.Context, p CreateWebhookParams) (*CreatedWebhook, error) {
	var res *maatv1.CreateWebhookResponse
	err := ws.c.call(ctx, false, func(ctx context.Context) error {
		r, err := ws.c.webhooks.CreateWebhook(ctx, connect.NewRequest(&maatv1.CreateWebhookRequest{
			ProjectId:     ws.c.projectID(p.ProjectID),
			Name:          p.Name,
			Url:           p.URL,
			SigningSecret: p.SigningSecret,
			EventTypes:    p.EventTypes,
			Enabled:       p.Enabled,
		}))
		if err != nil {
			return err
		}
		res = r.Msg
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &CreatedWebhook{
		Webhook:       webhookOf(res.GetWebhook()),
		SigningSecret: res.GetSigningSecret(),
	}, nil
}

// ListWebhooksParams 是列出 Webhook 的参数。
type ListWebhooksParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID string
}

// List 列出项目的全部活动 Webhook 订阅。
func (ws *Webhooks) List(ctx context.Context, p ListWebhooksParams) ([]*Webhook, error) {
	var res *maatv1.ListWebhooksResponse
	err := ws.c.call(ctx, true, func(ctx context.Context) error {
		r, err := ws.c.webhooks.ListWebhooks(ctx, connect.NewRequest(&maatv1.ListWebhooksRequest{
			ProjectId: ws.c.projectID(p.ProjectID),
		}))
		if err != nil {
			return err
		}
		res = r.Msg
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make([]*Webhook, 0, len(res.GetWebhooks()))
	for _, w := range res.GetWebhooks() {
		out = append(out, webhookOf(w))
	}
	return out, nil
}

// UpdateWebhookParams 是更新 Webhook 的参数。
type UpdateWebhookParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID         string
	WebhookID         string
	Name              *string
	URL               *string
	ReplaceEventTypes bool
	EventTypes        []string
	Enabled           *bool
	SigningSecret     *string
}

// Update 修改 Webhook 订阅配置或轮换签名密钥。
func (ws *Webhooks) Update(ctx context.Context, p UpdateWebhookParams) (*Webhook, error) {
	var res *maatv1.UpdateWebhookResponse
	err := ws.c.call(ctx, false, func(ctx context.Context) error {
		r, err := ws.c.webhooks.UpdateWebhook(ctx, connect.NewRequest(&maatv1.UpdateWebhookRequest{
			ProjectId:         ws.c.projectID(p.ProjectID),
			WebhookId:         p.WebhookID,
			Name:              p.Name,
			Url:               p.URL,
			ReplaceEventTypes: p.ReplaceEventTypes,
			EventTypes:        p.EventTypes,
			Enabled:           p.Enabled,
			SigningSecret:     p.SigningSecret,
		}))
		if err != nil {
			return err
		}
		res = r.Msg
		return nil
	})
	if err != nil {
		return nil, err
	}
	return webhookOf(res.GetWebhook()), nil
}

// Delete 删除指定的 Webhook 订阅。目标项目由 Client 的默认项目（WithProject）或项目级 API Key 决定。
func (ws *Webhooks) Delete(ctx context.Context, webhookID string) error {
	return ws.c.call(ctx, false, func(ctx context.Context) error {
		_, err := ws.c.webhooks.DeleteWebhook(ctx, connect.NewRequest(&maatv1.DeleteWebhookRequest{
			ProjectId: ws.c.projectID(""),
			WebhookId: webhookID,
		}))
		return err
	})
}

// ListWebhookDeliveriesParams 是查询 Webhook 投递记录的参数。
type ListWebhookDeliveriesParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID string
	WebhookID string
	Status    WebhookDeliveryStatus
	PageSize  uint32
}

var deliveryStatusToProto = map[WebhookDeliveryStatus]maatv1.WebhookDeliveryStatus{
	WebhookDeliveryPending:    maatv1.WebhookDeliveryStatus_WEBHOOK_DELIVERY_STATUS_PENDING,
	WebhookDeliveryDelivered:  maatv1.WebhookDeliveryStatus_WEBHOOK_DELIVERY_STATUS_DELIVERED,
	WebhookDeliveryDeadLetter: maatv1.WebhookDeliveryStatus_WEBHOOK_DELIVERY_STATUS_DEAD_LETTER,
}

// ListDeliveries 分页查询指定 Webhook 的投递记录，自动翻页。
func (ws *Webhooks) ListDeliveries(ctx context.Context, p ListWebhookDeliveriesParams) iter.Seq2[*WebhookDelivery, error] {
	prj := ws.c.projectID(p.ProjectID)
	status := deliveryStatusToProto[p.Status]
	return func(yield func(*WebhookDelivery, error) bool) {
		token := ""
		for {
			var res *maatv1.ListWebhookDeliveriesResponse
			err := ws.c.call(ctx, true, func(ctx context.Context) error {
				r, err := ws.c.webhooks.ListWebhookDeliveries(ctx, connect.NewRequest(&maatv1.ListWebhookDeliveriesRequest{
					ProjectId: prj,
					WebhookId: p.WebhookID,
					Status:    status,
					Page:      &maatv1.PageRequest{PageSize: p.PageSize, PageToken: token},
				}))
				if err != nil {
					return err
				}
				res = r.Msg
				return nil
			})
			if err != nil {
				yield(nil, err)
				return
			}
			for _, d := range res.GetDeliveries() {
				if !yield(webhookDeliveryOf(d), nil) {
					return
				}
			}
			if token = res.GetPage().GetNextPageToken(); token == "" {
				return
			}
		}
	}
}

const webhookSignaturePrefix = "sha256="

// VerifyWebhookSignature 使用常量时间 HMAC-SHA256 校验 Webhook 请求的 X-Maat-Signature 请求头：
// 期望格式为 "sha256=<hex(HMAC-SHA256(secret, timestamp + "." + body))>"。
func VerifyWebhookSignature(secret, timestamp string, body []byte, signature string) bool {
	if secret == "" || !strings.HasPrefix(signature, webhookSignaturePrefix) {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp))
	mac.Write([]byte{'.'})
	mac.Write(body)
	expected := webhookSignaturePrefix + hex.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(signature), []byte(expected))
}
