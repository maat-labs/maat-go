package maat

import (
	"context"
	"errors"
	"iter"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
)

// Agents 管理 Agent 模板与不可变版本（P2-S1）。
type Agents struct{ c *Client }

// Limits 是 Agent 的运行限额；0 或 nil 表示沿用平台默认值。
// ToolInlineWait 与 PendingToolTimeout 使用指针以区分“未设置（nil）”与“显式设为 0”（例如无限等待）。
type Limits struct {
	MaxStepsPerRun      uint32
	MaxToolCallsPerStep uint32
	ToolInlineWait      *time.Duration
	PendingToolTimeout  *time.Duration
	MaxThreads          uint32
	MaxTotalThreads     uint32
}

func (l Limits) isZero() bool {
	return l.MaxStepsPerRun == 0 && l.MaxToolCallsPerStep == 0 && l.ToolInlineWait == nil &&
		l.PendingToolTimeout == nil && l.MaxThreads == 0 && l.MaxTotalThreads == 0
}

func (l Limits) toProto() *maatv1.Limits {
	if l.isZero() {
		return nil
	}
	out := &maatv1.Limits{
		MaxStepsPerRun: l.MaxStepsPerRun, MaxToolCallsPerStep: l.MaxToolCallsPerStep,
		MaxThreads: l.MaxThreads, MaxTotalThreads: l.MaxTotalThreads,
	}
	if l.ToolInlineWait != nil {
		out.ToolInlineWait = durationpb.New(*l.ToolInlineWait)
	}
	if l.PendingToolTimeout != nil {
		out.PendingToolTimeout = durationpb.New(*l.PendingToolTimeout)
	}
	return out
}

func limitsOf(p *maatv1.Limits) *Limits {
	if p == nil {
		return nil
	}
	l := &Limits{
		MaxStepsPerRun: p.GetMaxStepsPerRun(), MaxToolCallsPerStep: p.GetMaxToolCallsPerStep(),
		MaxThreads: p.GetMaxThreads(), MaxTotalThreads: p.GetMaxTotalThreads(),
	}
	if p.GetToolInlineWait() != nil {
		d := p.GetToolInlineWait().AsDuration()
		l.ToolInlineWait = &d
	}
	if p.GetPendingToolTimeout() != nil {
		d := p.GetPendingToolTimeout().AsDuration()
		l.PendingToolTimeout = &d
	}
	if l.isZero() {
		return nil
	}
	return l
}

// SubAgentSpec 是 SubAgent 定义。
type SubAgentSpec struct {
	Name            string
	Description     string
	SystemPrompt    string
	Model           string
	Tools           []string
	MaxSteps        uint32
	AllowBackground bool
}

// CompactionSpec 是上下文压缩策略。
type CompactionSpec struct {
	Enabled          bool
	Threshold        float64
	KeepRecentTokens uint32
	ModelAlias       string
}

func (c CompactionSpec) isZero() bool { return c == (CompactionSpec{}) }

// AgentVersionSpec 是 Agent 版本的完整配置。
type AgentVersionSpec struct {
	SystemPrompt      string
	DefaultModelAlias string
	ParamsOverride    *ModelParams
	Limits            *Limits
	SubAgents         []SubAgentSpec
	Compaction        *CompactionSpec
	Harness           string
	ValidateToolArgs  *bool
}

func (s AgentVersionSpec) toProto(normalize bool) (*maatv1.AgentVersionSpec, error) {
	out := &maatv1.AgentVersionSpec{
		SystemPrompt: s.SystemPrompt, DefaultModelAlias: s.DefaultModelAlias,
		Harness: s.Harness, ValidateToolArgs: s.ValidateToolArgs,
	}
	if normalize && out.Harness == "" {
		out.Harness = "builtin"
	}
	if normalize && out.ValidateToolArgs != nil && *out.ValidateToolArgs {
		// 服务端 nil 与 true 等价（均启用参数 schema 校验）。
		out.ValidateToolArgs = nil
	}
	if s.ParamsOverride != nil {
		pp, err := s.ParamsOverride.toProto()
		if err != nil {
			return nil, err
		}
		out.ParamsOverride = pp
	}
	if s.Limits != nil {
		out.Limits = s.Limits.toProto()
	}
	for _, sa := range s.SubAgents {
		model := sa.Model
		if normalize && model == "" {
			model = "inherit"
		}
		var tools []string
		if len(sa.Tools) > 0 {
			tools = append([]string(nil), sa.Tools...)
		}
		out.Subagents = append(out.Subagents, &maatv1.SubAgentSpec{
			Name: sa.Name, Description: sa.Description, SystemPrompt: sa.SystemPrompt,
			Model: model, Tools: tools, MaxSteps: sa.MaxSteps, AllowBackground: sa.AllowBackground,
		})
	}
	if s.Compaction != nil && !s.Compaction.isZero() {
		out.Compaction = &maatv1.CompactionSpec{
			Enabled: s.Compaction.Enabled, Threshold: s.Compaction.Threshold,
			KeepRecentTokens: s.Compaction.KeepRecentTokens, ModelAlias: s.Compaction.ModelAlias,
		}
	}
	return out, nil
}

func agentVersionSpecOf(p *maatv1.AgentVersionSpec) AgentVersionSpec {
	if p == nil {
		return AgentVersionSpec{}
	}
	out := AgentVersionSpec{
		SystemPrompt: p.GetSystemPrompt(), DefaultModelAlias: p.GetDefaultModelAlias(),
		Limits: limitsOf(p.GetLimits()), Harness: p.GetHarness(), ValidateToolArgs: p.ValidateToolArgs,
	}
	if po := p.GetParamsOverride(); po != nil {
		mp := modelParamsOf(po)
		if !mp.isZero() {
			out.ParamsOverride = &mp
		}
	}
	for _, sa := range p.GetSubagents() {
		out.SubAgents = append(out.SubAgents, SubAgentSpec{
			Name: sa.GetName(), Description: sa.GetDescription(), SystemPrompt: sa.GetSystemPrompt(),
			Model: sa.GetModel(), Tools: append([]string(nil), sa.GetTools()...),
			MaxSteps: sa.GetMaxSteps(), AllowBackground: sa.GetAllowBackground(),
		})
	}
	if c := p.GetCompaction(); c != nil {
		cs := CompactionSpec{
			Enabled: c.GetEnabled(), Threshold: c.GetThreshold(),
			KeepRecentTokens: c.GetKeepRecentTokens(), ModelAlias: c.GetModelAlias(),
		}
		if !cs.isZero() {
			out.Compaction = &cs
		}
	}
	return out
}

// Agent 是 Agent 模板。
type Agent struct {
	ID             string
	ProjectID      string
	Name           string
	Description    string
	CurrentVersion uint32
	ArchivedAt     *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

func agentOf(p *maatv1.Agent) *Agent {
	out := &Agent{
		ID: p.GetId(), ProjectID: p.GetProjectId(), Name: p.GetName(), Description: p.GetDescription(),
		CurrentVersion: p.GetCurrentVersion(),
		CreatedAt:      p.GetCreatedAt().AsTime(), UpdatedAt: p.GetUpdatedAt().AsTime(),
	}
	if p.GetArchivedAt() != nil {
		t := p.GetArchivedAt().AsTime()
		out.ArchivedAt = &t
	}
	return out
}

// AgentVersion 是不可变的 Agent 版本。
type AgentVersion struct {
	AgentID   string
	Version   uint32
	Spec      AgentVersionSpec
	CreatedBy string
	CreatedAt time.Time
}

func agentVersionOf(p *maatv1.AgentVersion) *AgentVersion {
	if p == nil {
		return nil
	}
	return &AgentVersion{
		AgentID: p.GetAgentId(), Version: p.GetVersion(), Spec: agentVersionSpecOf(p.GetSpec()),
		CreatedBy: p.GetCreatedBy(), CreatedAt: p.GetCreatedAt().AsTime(),
	}
}

// CreateAgentParams 是创建 Agent 的参数。
type CreateAgentParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID      string
	Name           string
	Description    string
	InitialVersion *AgentVersionSpec
}

// CreateAgentResult 是 Create 的返回结果。
type CreateAgentResult struct {
	Agent   *Agent
	Version *AgentVersion
}

// Create 创建 Agent，可选同时创建初始版本。
func (as *Agents) Create(ctx context.Context, p CreateAgentParams) (*CreateAgentResult, error) {
	req := &maatv1.CreateAgentRequest{
		ProjectId: as.c.projectID(p.ProjectID), Name: p.Name, Description: p.Description,
	}
	if p.InitialVersion != nil {
		spec, err := p.InitialVersion.toProto(false)
		if err != nil {
			return nil, err
		}
		req.InitialVersion = spec
	}
	var res *maatv1.CreateAgentResponse
	err := as.c.call(ctx, false, func(ctx context.Context) error {
		r, err := as.c.agents.CreateAgent(ctx, connect.NewRequest(req))
		if err != nil {
			return err
		}
		res = r.Msg
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &CreateAgentResult{Agent: agentOf(res.GetAgent()), Version: agentVersionOf(res.GetVersion())}, nil
}

// Get 读取 Agent。目标项目由 Client 的默认项目（WithProject）或项目级 API Key 决定。
func (as *Agents) Get(ctx context.Context, agentID string) (*Agent, error) {
	var res *maatv1.GetAgentResponse
	err := as.c.call(ctx, true, func(ctx context.Context) error {
		r, err := as.c.agents.GetAgent(ctx, connect.NewRequest(&maatv1.GetAgentRequest{
			ProjectId: as.c.projectID(""), AgentId: agentID,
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
	return agentOf(res.GetAgent()), nil
}

// ListAgentsParams 是列出 Agent 的参数。
type ListAgentsParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID       string
	IncludeArchived bool
	PageSize        uint32
}

// List 列出项目的 Agent，自动翻页。
func (as *Agents) List(ctx context.Context, p ListAgentsParams) iter.Seq2[*Agent, error] {
	prj := as.c.projectID(p.ProjectID)
	return func(yield func(*Agent, error) bool) {
		token := ""
		for {
			var res *maatv1.ListAgentsResponse
			err := as.c.call(ctx, true, func(ctx context.Context) error {
				r, err := as.c.agents.ListAgents(ctx, connect.NewRequest(&maatv1.ListAgentsRequest{
					ProjectId: prj, IncludeArchived: p.IncludeArchived,
					Page: &maatv1.PageRequest{PageSize: p.PageSize, PageToken: token},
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
			for _, a := range res.GetAgents() {
				if !yield(agentOf(a), nil) {
					return
				}
			}
			if token = res.GetPage().GetNextPageToken(); token == "" {
				return
			}
		}
	}
}

// CreateAgentVersionParams 是创建新 Agent 版本的参数。
type CreateAgentVersionParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID  string
	AgentID    string
	Spec       AgentVersionSpec
	SetCurrent bool
}

// CreateAgentVersionResult 是 CreateVersion 的返回结果。
type CreateAgentVersionResult struct {
	Version *AgentVersion
	Agent   *Agent
}

// CreateVersion 为 Agent 创建不可变的新版本。
func (as *Agents) CreateVersion(ctx context.Context, p CreateAgentVersionParams) (*CreateAgentVersionResult, error) {
	spec, err := p.Spec.toProto(false)
	if err != nil {
		return nil, err
	}
	var res *maatv1.CreateAgentVersionResponse
	err = as.c.call(ctx, false, func(ctx context.Context) error {
		r, err := as.c.agents.CreateAgentVersion(ctx, connect.NewRequest(&maatv1.CreateAgentVersionRequest{
			ProjectId: as.c.projectID(p.ProjectID), AgentId: p.AgentID, Spec: spec, SetCurrent: p.SetCurrent,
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
	return &CreateAgentVersionResult{Version: agentVersionOf(res.GetVersion()), Agent: agentOf(res.GetAgent())}, nil
}

// GetVersion 读取 Agent 的指定版本；version 为 0 表示读取当前版本。
func (as *Agents) GetVersion(ctx context.Context, agentID string, version uint32) (*AgentVersion, error) {
	return as.getVersion(ctx, "", agentID, version)
}

func (as *Agents) getVersion(ctx context.Context, projectID, agentID string, version uint32) (*AgentVersion, error) {
	var res *maatv1.GetAgentVersionResponse
	err := as.c.call(ctx, true, func(ctx context.Context) error {
		r, err := as.c.agents.GetAgentVersion(ctx, connect.NewRequest(&maatv1.GetAgentVersionRequest{
			ProjectId: as.c.projectID(projectID), AgentId: agentID, Version: version,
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
	return agentVersionOf(res.GetVersion()), nil
}

// ListAgentVersionsParams 是列出 Agent 版本的参数。
type ListAgentVersionsParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID string
	PageSize  uint32
}

// ListVersions 按版本号升序列出 Agent 的所有版本，自动翻页。
func (as *Agents) ListVersions(ctx context.Context, agentID string, p ListAgentVersionsParams) iter.Seq2[*AgentVersion, error] {
	prj := as.c.projectID(p.ProjectID)
	return func(yield func(*AgentVersion, error) bool) {
		token := ""
		for {
			var res *maatv1.ListAgentVersionsResponse
			err := as.c.call(ctx, true, func(ctx context.Context) error {
				r, err := as.c.agents.ListAgentVersions(ctx, connect.NewRequest(&maatv1.ListAgentVersionsRequest{
					ProjectId: prj, AgentId: agentID, Page: &maatv1.PageRequest{PageSize: p.PageSize, PageToken: token},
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
			for _, v := range res.GetVersions() {
				if !yield(agentVersionOf(v), nil) {
					return
				}
			}
			if token = res.GetPage().GetNextPageToken(); token == "" {
				return
			}
		}
	}
}

// SetCurrentVersion 把已存在的版本设为当前版本。
func (as *Agents) SetCurrentVersion(ctx context.Context, agentID string, version uint32) (*Agent, error) {
	var res *maatv1.SetCurrentVersionResponse
	err := as.c.call(ctx, true, func(ctx context.Context) error {
		r, err := as.c.agents.SetCurrentVersion(ctx, connect.NewRequest(&maatv1.SetCurrentVersionRequest{
			ProjectId: as.c.projectID(""), AgentId: agentID, Version: version,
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
	return agentOf(res.GetAgent()), nil
}

// Archive 归档 Agent（幂等）。
func (as *Agents) Archive(ctx context.Context, agentID string) (*Agent, error) {
	var res *maatv1.ArchiveAgentResponse
	err := as.c.call(ctx, true, func(ctx context.Context) error {
		r, err := as.c.agents.ArchiveAgent(ctx, connect.NewRequest(&maatv1.ArchiveAgentRequest{
			ProjectId: as.c.projectID(""), AgentId: agentID,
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
	return agentOf(res.GetAgent()), nil
}

// Unarchive 取消归档 Agent（幂等）。
func (as *Agents) Unarchive(ctx context.Context, agentID string) (*Agent, error) {
	var res *maatv1.UnarchiveAgentResponse
	err := as.c.call(ctx, true, func(ctx context.Context) error {
		r, err := as.c.agents.UnarchiveAgent(ctx, connect.NewRequest(&maatv1.UnarchiveAgentRequest{
			ProjectId: as.c.projectID(""), AgentId: agentID,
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
	return agentOf(res.GetAgent()), nil
}

// EnsureAgentVersionParams 是 EnsureAgentVersion 的参数。
type EnsureAgentVersionParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID string
	AgentID   string
	Spec      AgentVersionSpec
}

// EnsureAgentVersionResult 是 EnsureAgentVersion 的返回结果。
type EnsureAgentVersionResult struct {
	Version *AgentVersion
	// Created 为真表示因规格变化（或 Agent 尚无版本）创建并切换到了新版本；为假表示复用当前版本。
	Created bool
}

// EnsureAgentVersion 幂等同步 Agent 当前版本：先读取当前版本并做规范化规格对比（忽略服务端默认值差异，
// 如空 harness 视为 "builtin"、空 subagent model 视为 "inherit"）；一致时直接返回当前版本不升版，
// 不一致或尚无版本时创建新版本并设为当前版本。
func (as *Agents) EnsureAgentVersion(ctx context.Context, p EnsureAgentVersionParams) (*EnsureAgentVersionResult, error) {
	wantProto, err := p.Spec.toProto(true)
	if err != nil {
		return nil, err
	}
	cur, err := as.getVersion(ctx, p.ProjectID, p.AgentID, 0)
	if err == nil {
		curProto, perr := cur.Spec.toProto(true)
		if perr != nil {
			return nil, perr
		}
		if proto.Equal(wantProto, curProto) {
			return &EnsureAgentVersionResult{Version: cur, Created: false}, nil
		}
	} else {
		var me *MaatError
		if !errors.As(err, &me) || me.Code != connect.CodeFailedPrecondition || me.Reason != "agent_has_no_version" {
			return nil, err
		}
	}
	created, err := as.CreateVersion(ctx, CreateAgentVersionParams{
		ProjectID: p.ProjectID, AgentID: p.AgentID, Spec: p.Spec, SetCurrent: true,
	})
	if err != nil {
		return nil, err
	}
	return &EnsureAgentVersionResult{Version: created.Version, Created: true}, nil
}
