package maat

import (
	"context"
	"fmt"
	"iter"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
)

// Models 管理模型别名并查询项目可用模型（P2-S1）。
type Models struct{ c *Client }

// Capabilities 是上游模型的能力标记。
type Capabilities struct {
	Tools                  bool
	ParallelToolCalls      bool
	StreamUsage            bool
	ReasoningField         bool
	MultipleSystemMessages bool
}

// ReasoningEffort 是推理强度。
type ReasoningEffort string

// 推理强度常量。
const (
	ReasoningLow    ReasoningEffort = "low"
	ReasoningMedium ReasoningEffort = "medium"
	ReasoningHigh   ReasoningEffort = "high"
)

var reasoningEffortToProto = map[ReasoningEffort]maatv1.ReasoningEffort{
	"":              maatv1.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED,
	ReasoningLow:    maatv1.ReasoningEffort_REASONING_EFFORT_LOW,
	ReasoningMedium: maatv1.ReasoningEffort_REASONING_EFFORT_MEDIUM,
	ReasoningHigh:   maatv1.ReasoningEffort_REASONING_EFFORT_HIGH,
}

// ModelParams 是推理参数。未设置的字段不下发给上游。
type ModelParams struct {
	Temperature     *float64
	TopP            *float64
	MaxTokens       *uint32
	ReasoningEffort ReasoningEffort
	ExtraBody       map[string]any
}

func (p ModelParams) isZero() bool {
	return p.Temperature == nil && p.TopP == nil && p.MaxTokens == nil && p.ReasoningEffort == "" && len(p.ExtraBody) == 0
}

func (p ModelParams) toProto() (*maatv1.ModelParams, error) {
	if p.isZero() {
		return nil, nil
	}
	effort, ok := reasoningEffortToProto[p.ReasoningEffort]
	if !ok {
		return nil, fmt.Errorf("maat: unknown reasoning effort %q", p.ReasoningEffort)
	}
	out := &maatv1.ModelParams{
		Temperature: p.Temperature, TopP: p.TopP, MaxTokens: p.MaxTokens, ReasoningEffort: effort,
	}
	if len(p.ExtraBody) > 0 {
		s, err := structpb.NewStruct(p.ExtraBody)
		if err != nil {
			return nil, fmt.Errorf("maat: invalid extra_body: %w", err)
		}
		out.ExtraBody = s
	}
	return out, nil
}

func modelParamsOf(p *maatv1.ModelParams) ModelParams {
	if p == nil {
		return ModelParams{}
	}
	out := ModelParams{
		Temperature: p.Temperature, TopP: p.TopP, MaxTokens: p.MaxTokens,
		ReasoningEffort: enumOf[ReasoningEffort](p.GetReasoningEffort(), "REASONING_EFFORT_"),
	}
	if p.GetExtraBody() != nil {
		out.ExtraBody = p.GetExtraBody().AsMap()
	}
	return out
}

func capabilitiesToProto(c Capabilities) *maatv1.Capabilities {
	return &maatv1.Capabilities{
		Tools: c.Tools, ParallelToolCalls: c.ParallelToolCalls, StreamUsage: c.StreamUsage,
		ReasoningField: c.ReasoningField, MultipleSystemMessages: c.MultipleSystemMessages,
	}
}

func capabilitiesOf(c *maatv1.Capabilities) Capabilities {
	if c == nil {
		return Capabilities{}
	}
	return Capabilities{
		Tools: c.GetTools(), ParallelToolCalls: c.GetParallelToolCalls(), StreamUsage: c.GetStreamUsage(),
		ReasoningField: c.GetReasoningField(), MultipleSystemMessages: c.GetMultipleSystemMessages(),
	}
}

// ModelProtocol 指定上游 LLM 的线协议（P2-S5）。
type ModelProtocol string

// 支持的上游线协议。
const (
	ProtocolOpenAIChat        ModelProtocol = "openai_chat"
	ProtocolAnthropicMessages ModelProtocol = "anthropic_messages"
)

var modelProtocolToProto = map[ModelProtocol]maatv1.ModelProtocol{
	"":                        maatv1.ModelProtocol_MODEL_PROTOCOL_UNSPECIFIED,
	ProtocolOpenAIChat:        maatv1.ModelProtocol_MODEL_PROTOCOL_OPENAI_CHAT,
	ProtocolAnthropicMessages: maatv1.ModelProtocol_MODEL_PROTOCOL_ANTHROPIC_MESSAGES,
}

func protocolToProto(p ModelProtocol) (maatv1.ModelProtocol, error) {
	v, ok := modelProtocolToProto[p]
	if !ok {
		return maatv1.ModelProtocol_MODEL_PROTOCOL_UNSPECIFIED, fmt.Errorf("maat: unknown model protocol %q", p)
	}
	return v, nil
}

func protocolOf(p maatv1.ModelProtocol) ModelProtocol {
	return enumOf[ModelProtocol](p, "MODEL_PROTOCOL_")
}

// ModelAlias 是项目内唯一的模型别名配置。
type ModelAlias struct {
	ID              string
	ProjectID       string
	Alias           string
	DisplayName     string
	CredentialID    string
	UpstreamModel   string
	Protocol        ModelProtocol
	Capabilities    Capabilities
	Params          ModelParams
	ContextWindow   uint32
	MaxOutputTokens uint32
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

func modelAliasOf(p *maatv1.ModelAlias) *ModelAlias {
	return &ModelAlias{
		ID: p.GetId(), ProjectID: p.GetProjectId(), Alias: p.GetAlias(), DisplayName: p.GetDisplayName(),
		CredentialID: p.GetCredentialId(), UpstreamModel: p.GetUpstreamModel(), Protocol: protocolOf(p.GetProtocol()),
		Capabilities: capabilitiesOf(p.GetCapabilities()), Params: modelParamsOf(p.GetParams()),
		ContextWindow: p.GetContextWindow(), MaxOutputTokens: p.GetMaxOutputTokens(),
		CreatedAt: p.GetCreatedAt().AsTime(), UpdatedAt: p.GetUpdatedAt().AsTime(),
	}
}

// Model 是 SDK 可见的可用模型摘要（不含凭据信息）。
type Model struct {
	Alias           string
	DisplayName     string
	Protocol        ModelProtocol
	Capabilities    Capabilities
	ContextWindow   uint32
	MaxOutputTokens uint32
}

// CreateModelAliasParams 是创建模型别名的参数。
type CreateModelAliasParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID       string
	Alias           string
	DisplayName     string
	CredentialID    string
	UpstreamModel   string
	Protocol        ModelProtocol
	Capabilities    Capabilities
	Params          ModelParams
	ContextWindow   uint32
	MaxOutputTokens uint32
}

// Create 创建模型别名。
func (ms *Models) Create(ctx context.Context, p CreateModelAliasParams) (*ModelAlias, error) {
	params, err := p.Params.toProto()
	if err != nil {
		return nil, err
	}
	protoVal, err := protocolToProto(p.Protocol)
	if err != nil {
		return nil, err
	}
	req := &maatv1.CreateModelAliasRequest{
		ProjectId: ms.c.projectID(p.ProjectID),
		ModelAlias: &maatv1.ModelAlias{
			Alias: p.Alias, DisplayName: p.DisplayName, CredentialId: p.CredentialID,
			UpstreamModel: p.UpstreamModel, Protocol: protoVal, Capabilities: capabilitiesToProto(p.Capabilities),
			Params: params, ContextWindow: p.ContextWindow, MaxOutputTokens: p.MaxOutputTokens,
		},
	}
	var res *maatv1.CreateModelAliasResponse
	err = ms.c.call(ctx, false, func(ctx context.Context) error {
		r, err := ms.c.modelAliases.CreateModelAlias(ctx, connect.NewRequest(req))
		if err != nil {
			return err
		}
		res = r.Msg
		return nil
	})
	if err != nil {
		return nil, err
	}
	return modelAliasOf(res.GetModelAlias()), nil
}

// Get 按 ID 读取模型别名。目标项目由 Client 的默认项目（WithProject）或项目级 API Key 决定。
func (ms *Models) Get(ctx context.Context, id string) (*ModelAlias, error) {
	var res *maatv1.GetModelAliasResponse
	err := ms.c.call(ctx, true, func(ctx context.Context) error {
		r, err := ms.c.modelAliases.GetModelAlias(ctx, connect.NewRequest(&maatv1.GetModelAliasRequest{
			ProjectId: ms.c.projectID(""), ModelAliasId: id,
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
	return modelAliasOf(res.GetModelAlias()), nil
}

// ListModelAliasesParams 是列出模型别名的参数。
type ListModelAliasesParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID string
	PageSize  uint32
}

// List 列出项目的模型别名，自动翻页。
func (ms *Models) List(ctx context.Context, p ListModelAliasesParams) iter.Seq2[*ModelAlias, error] {
	prj := ms.c.projectID(p.ProjectID)
	return func(yield func(*ModelAlias, error) bool) {
		token := ""
		for {
			var res *maatv1.ListModelAliasesResponse
			err := ms.c.call(ctx, true, func(ctx context.Context) error {
				r, err := ms.c.modelAliases.ListModelAliases(ctx, connect.NewRequest(&maatv1.ListModelAliasesRequest{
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
			for _, a := range res.GetModelAliases() {
				if !yield(modelAliasOf(a), nil) {
					return
				}
			}
			if token = res.GetPage().GetNextPageToken(); token == "" {
				return
			}
		}
	}
}

// UpdateModelAliasParams 是修改模型别名的参数；非 nil 字段会加入 update_mask。alias 本身不可修改。
type UpdateModelAliasParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID       string
	ID              string
	DisplayName     *string
	CredentialID    *string
	UpstreamModel   *string
	Protocol        *ModelProtocol
	Capabilities    *Capabilities
	Params          *ModelParams
	ContextWindow   *uint32
	MaxOutputTokens *uint32
}

// Update 修改模型别名配置。
func (ms *Models) Update(ctx context.Context, p UpdateModelAliasParams) (*ModelAlias, error) {
	ma := &maatv1.ModelAlias{Id: p.ID}
	var paths []string
	if p.DisplayName != nil {
		ma.DisplayName = *p.DisplayName
		paths = append(paths, "display_name")
	}
	if p.CredentialID != nil {
		ma.CredentialId = *p.CredentialID
		paths = append(paths, "credential_id")
	}
	if p.UpstreamModel != nil {
		ma.UpstreamModel = *p.UpstreamModel
		paths = append(paths, "upstream_model")
	}
	if p.Protocol != nil {
		protoVal, err := protocolToProto(*p.Protocol)
		if err != nil {
			return nil, err
		}
		ma.Protocol = protoVal
		paths = append(paths, "protocol")
	}
	if p.Capabilities != nil {
		ma.Capabilities = capabilitiesToProto(*p.Capabilities)
		paths = append(paths, "capabilities")
	}
	if p.Params != nil {
		pp, err := p.Params.toProto()
		if err != nil {
			return nil, err
		}
		ma.Params = pp
		paths = append(paths, "params")
	}
	if p.ContextWindow != nil {
		ma.ContextWindow = *p.ContextWindow
		paths = append(paths, "context_window")
	}
	if p.MaxOutputTokens != nil {
		ma.MaxOutputTokens = *p.MaxOutputTokens
		paths = append(paths, "max_output_tokens")
	}
	var res *maatv1.UpdateModelAliasResponse
	err := ms.c.call(ctx, false, func(ctx context.Context) error {
		r, err := ms.c.modelAliases.UpdateModelAlias(ctx, connect.NewRequest(&maatv1.UpdateModelAliasRequest{
			ProjectId: ms.c.projectID(p.ProjectID), ModelAlias: ma, UpdateMask: &fieldmaskpb.FieldMask{Paths: paths},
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
	return modelAliasOf(res.GetModelAlias()), nil
}

// Delete 删除模型别名。
func (ms *Models) Delete(ctx context.Context, id string) error {
	return ms.c.call(ctx, false, func(ctx context.Context) error {
		_, err := ms.c.modelAliases.DeleteModelAlias(ctx, connect.NewRequest(&maatv1.DeleteModelAliasRequest{
			ProjectId: ms.c.projectID(""), ModelAliasId: id,
		}))
		return err
	})
}

// ListModelsParams 是查询 SDK 可见模型列表的参数。
type ListModelsParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID string
	PageSize  uint32
}

// ListAvailable 列出项目可用的模型（调用 ModelService.ListModels，仅要求 models:read）。
func (ms *Models) ListAvailable(ctx context.Context, p ListModelsParams) iter.Seq2[*Model, error] {
	prj := ms.c.projectID(p.ProjectID)
	return func(yield func(*Model, error) bool) {
		token := ""
		for {
			var res *maatv1.ListModelsResponse
			err := ms.c.call(ctx, true, func(ctx context.Context) error {
				r, err := ms.c.models.ListModels(ctx, connect.NewRequest(&maatv1.ListModelsRequest{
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
			for _, m := range res.GetModels() {
				if !yield(&Model{
					Alias: m.GetAlias(), DisplayName: m.GetDisplayName(),
					Protocol:      protocolOf(m.GetProtocol()),
					Capabilities:  capabilitiesOf(m.GetCapabilities()),
					ContextWindow: m.GetContextWindow(), MaxOutputTokens: m.GetMaxOutputTokens(),
				}, nil) {
					return
				}
			}
			if token = res.GetPage().GetNextPageToken(); token == "" {
				return
			}
		}
	}
}
