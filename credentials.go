package maat

import (
	"context"
	"iter"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
)

// Credentials 管理项目的 LLM 端点凭据（P2-S1）。
type Credentials struct{ c *Client }

// CredentialStatus 是凭据状态。
type CredentialStatus string

// 凭据状态常量。
const (
	CredentialActive   CredentialStatus = "active"
	CredentialDisabled CredentialStatus = "disabled"
)

// Credential 是凭据的只读视图：不含明文密钥，只给末 4 位提示与额外请求头名字。
type Credential struct {
	ID               string
	ProjectID        string
	Name             string
	BaseURL          string
	KeyHint          string
	ExtraHeaderNames []string
	Status           CredentialStatus
	LastVerifiedAt   *time.Time
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

func credentialOf(p *maatv1.Credential) *Credential {
	out := &Credential{
		ID: p.GetId(), ProjectID: p.GetProjectId(), Name: p.GetName(), BaseURL: p.GetBaseUrl(),
		KeyHint: p.GetKeyHint(), ExtraHeaderNames: append([]string(nil), p.GetExtraHeaderNames()...),
		Status:    enumOf[CredentialStatus](p.GetStatus(), "CREDENTIAL_STATUS_"),
		CreatedAt: p.GetCreatedAt().AsTime(), UpdatedAt: p.GetUpdatedAt().AsTime(),
	}
	if p.GetLastVerifiedAt() != nil {
		t := p.GetLastVerifiedAt().AsTime()
		out.LastVerifiedAt = &t
	}
	return out
}

// CreateCredentialParams 是创建凭据的参数。
type CreateCredentialParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID    string
	Name         string
	BaseURL      string
	APIKey       string
	ExtraHeaders map[string]string
}

// Create 创建 LLM 端点凭据。
func (cs *Credentials) Create(ctx context.Context, p CreateCredentialParams) (*Credential, error) {
	var res *maatv1.CreateCredentialResponse
	err := cs.c.call(ctx, false, func(ctx context.Context) error {
		r, err := cs.c.credentials.CreateCredential(ctx, connect.NewRequest(&maatv1.CreateCredentialRequest{
			ProjectId: cs.c.projectID(p.ProjectID), Name: p.Name, BaseUrl: p.BaseURL,
			ApiKey: p.APIKey, ExtraHeaders: p.ExtraHeaders,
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
	return credentialOf(res.GetCredential()), nil
}

// Get 读取凭据。目标项目由 Client 的默认项目（WithProject）或项目级 API Key 决定。
func (cs *Credentials) Get(ctx context.Context, id string) (*Credential, error) {
	var res *maatv1.GetCredentialResponse
	err := cs.c.call(ctx, true, func(ctx context.Context) error {
		r, err := cs.c.credentials.GetCredential(ctx, connect.NewRequest(&maatv1.GetCredentialRequest{
			ProjectId: cs.c.projectID(""), CredentialId: id,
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
	return credentialOf(res.GetCredential()), nil
}

// ListCredentialsParams 是列出凭据的参数。
type ListCredentialsParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID string
	PageSize  uint32
}

// List 列出项目的凭据，自动翻页。
func (cs *Credentials) List(ctx context.Context, p ListCredentialsParams) iter.Seq2[*Credential, error] {
	prj := cs.c.projectID(p.ProjectID)
	return func(yield func(*Credential, error) bool) {
		token := ""
		for {
			var res *maatv1.ListCredentialsResponse
			err := cs.c.call(ctx, true, func(ctx context.Context) error {
				r, err := cs.c.credentials.ListCredentials(ctx, connect.NewRequest(&maatv1.ListCredentialsRequest{
					ProjectId: prj, Page: &maatv1.PageRequest{PageSize: p.PageSize, PageToken: token},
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
			for _, cr := range res.GetCredentials() {
				if !yield(credentialOf(cr), nil) {
					return
				}
			}
			if token = res.GetPage().GetNextPageToken(); token == "" {
				return
			}
		}
	}
}

// UpdateCredentialParams 是修改凭据的参数；非 nil 字段会加入 update_mask。
type UpdateCredentialParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID    string
	CredentialID string
	Name         *string
	BaseURL      *string
	// ExtraHeaders 非 nil 时整体替换额外请求头（指向空 map 表示清空）。
	ExtraHeaders *map[string]string
}

// Update 修改凭据的 name、base_url 或 extra_headers。
func (cs *Credentials) Update(ctx context.Context, p UpdateCredentialParams) (*Credential, error) {
	req := &maatv1.UpdateCredentialRequest{
		ProjectId: cs.c.projectID(p.ProjectID), CredentialId: p.CredentialID,
	}
	var paths []string
	if p.Name != nil {
		req.Name = *p.Name
		paths = append(paths, "name")
	}
	if p.BaseURL != nil {
		req.BaseUrl = *p.BaseURL
		paths = append(paths, "base_url")
	}
	if p.ExtraHeaders != nil {
		req.ExtraHeaders = *p.ExtraHeaders
		paths = append(paths, "extra_headers")
	}
	req.UpdateMask = &fieldmaskpb.FieldMask{Paths: paths}
	var res *maatv1.UpdateCredentialResponse
	err := cs.c.call(ctx, false, func(ctx context.Context) error {
		r, err := cs.c.credentials.UpdateCredential(ctx, connect.NewRequest(req))
		if err != nil {
			return err
		}
		res = r.Msg
		return nil
	})
	if err != nil {
		return nil, err
	}
	return credentialOf(res.GetCredential()), nil
}

// RotateKey 轮换凭据的 API Key。目标项目由 Client 的默认项目（WithProject）或项目级 API Key 决定。
func (cs *Credentials) RotateKey(ctx context.Context, id, apiKey string) (*Credential, error) {
	var res *maatv1.RotateCredentialKeyResponse
	err := cs.c.call(ctx, false, func(ctx context.Context) error {
		r, err := cs.c.credentials.RotateCredentialKey(ctx, connect.NewRequest(&maatv1.RotateCredentialKeyRequest{
			ProjectId: cs.c.projectID(""), CredentialId: id, ApiKey: apiKey,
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
	return credentialOf(res.GetCredential()), nil
}

// Delete 删除凭据（仍被模型别名引用时会失败）。
func (cs *Credentials) Delete(ctx context.Context, id string) error {
	return cs.c.call(ctx, false, func(ctx context.Context) error {
		_, err := cs.c.credentials.DeleteCredential(ctx, connect.NewRequest(&maatv1.DeleteCredentialRequest{
			ProjectId: cs.c.projectID(""), CredentialId: id,
		}))
		return err
	})
}

// TestCredentialParams 是测试凭据连通性的参数。
type TestCredentialParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID    string
	CredentialID string
	// UpstreamModel 可选：/models 不可用时用该上游模型名发一次 max_tokens=1 的探测请求。
	UpstreamModel string
}

// TestCredentialResult 是连通性测试结果。
type TestCredentialResult struct {
	OK         bool
	StatusCode int32
	LatencyMS  uint32
	Method     string
	Error      string
}

// Test 探测凭据到上游 LLM 端点的连通性。
func (cs *Credentials) Test(ctx context.Context, p TestCredentialParams) (*TestCredentialResult, error) {
	var res *maatv1.TestCredentialResponse
	err := cs.c.call(ctx, false, func(ctx context.Context) error {
		r, err := cs.c.credentials.TestCredential(ctx, connect.NewRequest(&maatv1.TestCredentialRequest{
			ProjectId: cs.c.projectID(p.ProjectID), CredentialId: p.CredentialID, UpstreamModel: p.UpstreamModel,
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
	return &TestCredentialResult{
		OK: res.GetOk(), StatusCode: res.GetStatusCode(), LatencyMS: res.GetLatencyMs(),
		Method: res.GetMethod(), Error: res.GetError(),
	}, nil
}
