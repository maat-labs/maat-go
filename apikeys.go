package maat

import (
	"context"
	"iter"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
)

// ApiKeys 管理项目级与组织级 API Key（P2-S1）。
type ApiKeys struct{ c *Client }

// APIKey 是 API Key 的只读视图（不含密钥明文与哈希）。
// ProjectID 非空时为项目级 Key；为空时为组织级 Service Key。
type APIKey struct {
	ID         string
	OrgID      string
	ProjectID  string
	Name       string
	Prefix     string
	Scopes     []string
	CreatedBy  string
	ExpiresAt  *time.Time
	LastUsedAt *time.Time
	RevokedAt  *time.Time
	CreatedAt  time.Time
}

func apiKeyOf(p *maatv1.ApiKey) APIKey {
	out := APIKey{
		ID: p.GetId(), OrgID: p.GetOrgId(), ProjectID: p.GetProjectId(), Name: p.GetName(),
		Prefix: p.GetPrefix(), Scopes: append([]string(nil), p.GetScopes()...), CreatedBy: p.GetCreatedBy(),
		CreatedAt: p.GetCreatedAt().AsTime(),
	}
	if p.GetExpiresAt() != nil {
		t := p.GetExpiresAt().AsTime()
		out.ExpiresAt = &t
	}
	if p.GetLastUsedAt() != nil {
		t := p.GetLastUsedAt().AsTime()
		out.LastUsedAt = &t
	}
	if p.GetRevokedAt() != nil {
		t := p.GetRevokedAt().AsTime()
		out.RevokedAt = &t
	}
	return out
}

// resolveKeyTarget 决定 ApiKeyService 请求的目标项目与组织：
// 显式指定了 OrgID 且未指定 ProjectID 时表示操作组织级 Service Key，不回退到 Client 的默认项目；
// 二者皆空时回退到 Client 的默认项目（WithProject）。
func (ks *ApiKeys) resolveKeyTarget(orgID, projectID string) (outOrg, outPrj string) {
	if projectID != "" {
		return orgID, projectID
	}
	if orgID != "" {
		return orgID, ""
	}
	return "", ks.c.cfg.projectID
}

// CreateAPIKeyParams 是创建 API Key 的参数。
type CreateAPIKeyParams struct {
	// OrgID 非空且 ProjectID 为空时创建组织级 Service Key。
	OrgID string
	// ProjectID 非空时创建项目级 Key；OrgID 与 ProjectID 均为空时使用 Client 的默认项目（WithProject）。
	ProjectID string
	Name      string
	Scopes    []string
	ExpiresAt *time.Time
}

// CreateAPIKeyResult 包含新 Key 信息与明文（明文只返回这一次）。
type CreateAPIKeyResult struct {
	APIKey    APIKey
	Plaintext string
}

// Create 创建项目级或组织级 API Key。
func (ks *ApiKeys) Create(ctx context.Context, p CreateAPIKeyParams) (*CreateAPIKeyResult, error) {
	orgID, prjID := ks.resolveKeyTarget(p.OrgID, p.ProjectID)
	req := &maatv1.CreateApiKeyRequest{
		OrgId: orgID, ProjectId: prjID, Name: p.Name, Scopes: p.Scopes,
	}
	if p.ExpiresAt != nil {
		req.ExpiresAt = timestamppb.New(*p.ExpiresAt)
	}
	var res *maatv1.CreateApiKeyResponse
	err := ks.c.call(ctx, false, func(ctx context.Context) error {
		r, err := ks.c.apiKeys.CreateApiKey(ctx, connect.NewRequest(req))
		if err != nil {
			return err
		}
		res = r.Msg
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &CreateAPIKeyResult{APIKey: apiKeyOf(res.GetApiKey()), Plaintext: res.GetPlaintext()}, nil
}

// ListAPIKeysParams 是列出 API Key 的参数。
type ListAPIKeysParams struct {
	// OrgID 非空且 ProjectID 为空时列出组织级 Service Key。
	OrgID string
	// ProjectID 非空时列出项目级 Key；OrgID 与 ProjectID 均为空时使用 Client 的默认项目（WithProject）。
	ProjectID      string
	IncludeRevoked bool
	PageSize       uint32
}

// List 列出项目级或组织级 API Key，自动翻页。
func (ks *ApiKeys) List(ctx context.Context, p ListAPIKeysParams) iter.Seq2[APIKey, error] {
	orgID, prjID := ks.resolveKeyTarget(p.OrgID, p.ProjectID)
	return func(yield func(APIKey, error) bool) {
		token := ""
		for {
			var res *maatv1.ListApiKeysResponse
			err := ks.c.call(ctx, true, func(ctx context.Context) error {
				r, err := ks.c.apiKeys.ListApiKeys(ctx, connect.NewRequest(&maatv1.ListApiKeysRequest{
					OrgId: orgID, ProjectId: prjID, IncludeRevoked: p.IncludeRevoked,
					Page: &maatv1.PageRequest{PageSize: p.PageSize, PageToken: token},
				}))
				if err != nil {
					return err
				}
				res = r.Msg
				return nil
			})
			if err != nil {
				yield(APIKey{}, err)
				return
			}
			for _, k := range res.GetApiKeys() {
				if !yield(apiKeyOf(k), nil) {
					return
				}
			}
			if token = res.GetPage().GetNextPageToken(); token == "" {
				return
			}
		}
	}
}

// RevokeAPIKeyParams 是吊销 API Key 的参数。
type RevokeAPIKeyParams struct {
	// OrgID 非空且 ProjectID 为空时吊销组织级 Service Key。
	OrgID string
	// ProjectID 非空时吊销项目级 Key；OrgID 与 ProjectID 均为空时使用 Client 的默认项目（WithProject）。
	ProjectID string
	APIKeyID  string
}

// Revoke 吊销项目级或组织级 API Key（幂等，保留第一次吊销时间）。
func (ks *ApiKeys) Revoke(ctx context.Context, p RevokeAPIKeyParams) (*APIKey, error) {
	orgID, prjID := ks.resolveKeyTarget(p.OrgID, p.ProjectID)
	var res *maatv1.RevokeApiKeyResponse
	err := ks.c.call(ctx, true, func(ctx context.Context) error {
		r, err := ks.c.apiKeys.RevokeApiKey(ctx, connect.NewRequest(&maatv1.RevokeApiKeyRequest{
			OrgId: orgID, ProjectId: prjID, ApiKeyId: p.APIKeyID,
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
	k := apiKeyOf(res.GetApiKey())
	return &k, nil
}
