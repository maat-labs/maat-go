package maat

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
)

func maatErrDetail(code connect.Code, reason, msg string) *connect.Error {
	ce := connect.NewError(code, errors.New(msg))
	if detail, err := connect.NewErrorDetail(&maatv1.ErrorInfo{Reason: reason}); err == nil {
		ce.AddDetail(detail)
	}
	return ce
}

func TestProjectsManagement(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	var gotCreate *maatv1.CreateProjectRequest
	var gotUpdate *maatv1.UpdateProjectRequest
	var gotDelete *maatv1.DeleteProjectRequest
	f := &fakeBackend{
		createProject: func(req *maatv1.CreateProjectRequest) (*maatv1.CreateProjectResponse, error) {
			gotCreate = req
			return &maatv1.CreateProjectResponse{Project: &maatv1.Project{
				Id: "prj_1", OrgId: "org_1", Name: req.GetName(), Slug: req.GetSlug(),
				CreatedAt: timestamppb.New(now), UpdatedAt: timestamppb.New(now),
			}}, nil
		},
		getProject: func(req *maatv1.GetProjectRequest) (*maatv1.GetProjectResponse, error) {
			return &maatv1.GetProjectResponse{Project: &maatv1.Project{
				Id: req.GetProjectId(), OrgId: "org_1", Name: "Alpha", Slug: "alpha",
				Quotas:    &maatv1.ProjectQuotas{MaxRunningSessions: 20, RateLimitRps: 100, RateLimitBurst: 200},
				Retention: &maatv1.RetentionPolicy{ArchiveAfter: durationpb.New(48 * time.Hour), PurgeAfter: durationpb.New(72 * time.Hour)},
				CreatedAt: timestamppb.New(now), UpdatedAt: timestamppb.New(now),
			}}, nil
		},
		listProjects: func(req *maatv1.ListProjectsRequest) (*maatv1.ListProjectsResponse, error) {
			if req.GetPage().GetPageToken() == "" {
				return &maatv1.ListProjectsResponse{
					Projects: []*maatv1.Project{{Id: "prj_1", OrgId: "org_1", Name: "Alpha", Slug: "alpha"}},
					Page:     &maatv1.PageResponse{NextPageToken: "prj_1"},
				}, nil
			}
			return &maatv1.ListProjectsResponse{
				Projects: []*maatv1.Project{{Id: "prj_2", OrgId: "org_1", Name: "Beta", Slug: "beta"}},
			}, nil
		},
		updateProject: func(req *maatv1.UpdateProjectRequest) (*maatv1.UpdateProjectResponse, error) {
			gotUpdate = req
			return &maatv1.UpdateProjectResponse{Project: req.GetProject()}, nil
		},
		deleteProject: func(req *maatv1.DeleteProjectRequest) (*maatv1.DeleteProjectResponse, error) {
			gotDelete = req
			return &maatv1.DeleteProjectResponse{}, nil
		},
	}
	c := newTestClient(t, f)
	ctx := context.Background()

	p, err := c.Projects.Create(ctx, CreateProjectParams{OrgID: "org_1", Name: "Alpha", Slug: "alpha"})
	if err != nil || p.ID != "prj_1" || gotCreate.GetOrgId() != "org_1" || gotCreate.GetSlug() != "alpha" {
		t.Fatalf("Create = %+v, %v", p, err)
	}
	got, err := c.Projects.Get(ctx, "prj_1")
	if err != nil || got.Quotas.MaxRunningSessions != 20 || got.Retention.ArchiveAfter != 48*time.Hour {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	var ids []string
	for prj, err := range c.Projects.List(ctx, ListProjectsParams{OrgID: "org_1", PageSize: 1}) {
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, prj.ID)
	}
	if !slices.Equal(ids, []string{"prj_1", "prj_2"}) {
		t.Fatalf("List = %v", ids)
	}
	renamed := "Alpha v2"
	upd, err := c.Projects.Update(ctx, UpdateProjectParams{
		ProjectID: "prj_1", Name: &renamed, Quotas: &ProjectQuotas{MaxRunningSessions: 50},
	})
	if err != nil || upd.Name != "Alpha v2" || !slices.Equal(gotUpdate.GetUpdateMask().GetPaths(), []string{"name", "quotas"}) {
		t.Fatalf("Update = %+v, mask=%v, %v", upd, gotUpdate.GetUpdateMask().GetPaths(), err)
	}
	if err := c.Projects.Delete(ctx, "prj_1", "alpha"); err != nil || gotDelete.GetProjectId() != "prj_1" || gotDelete.GetConfirmSlug() != "alpha" {
		t.Fatalf("Delete = %v, req=%v", err, gotDelete)
	}
}

func TestCredentialsAndModelsManagement(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	var seenProjects []string
	f := &fakeBackend{
		createCred: func(req *maatv1.CreateCredentialRequest) (*maatv1.CreateCredentialResponse, error) {
			seenProjects = append(seenProjects, req.GetProjectId())
			return &maatv1.CreateCredentialResponse{Credential: &maatv1.Credential{
				Id: "crd_1", ProjectId: req.GetProjectId(), Name: req.GetName(), BaseUrl: req.GetBaseUrl(),
				KeyHint: "abcd", ExtraHeaderNames: []string{"X-Org"}, Status: maatv1.CredentialStatus_CREDENTIAL_STATUS_ACTIVE,
				CreatedAt: timestamppb.New(now), UpdatedAt: timestamppb.New(now),
			}}, nil
		},
		getCred: func(req *maatv1.GetCredentialRequest) (*maatv1.GetCredentialResponse, error) {
			seenProjects = append(seenProjects, req.GetProjectId())
			return &maatv1.GetCredentialResponse{Credential: &maatv1.Credential{
				Id: req.GetCredentialId(), ProjectId: req.GetProjectId(), Name: "openai", KeyHint: "abcd",
				Status: maatv1.CredentialStatus_CREDENTIAL_STATUS_ACTIVE,
			}}, nil
		},
		listCreds: func(req *maatv1.ListCredentialsRequest) (*maatv1.ListCredentialsResponse, error) {
			seenProjects = append(seenProjects, req.GetProjectId())
			return &maatv1.ListCredentialsResponse{Credentials: []*maatv1.Credential{{Id: "crd_1", ProjectId: req.GetProjectId()}}}, nil
		},
		updateCred: func(req *maatv1.UpdateCredentialRequest) (*maatv1.UpdateCredentialResponse, error) {
			if !slices.Equal(req.GetUpdateMask().GetPaths(), []string{"name", "extra_headers"}) {
				t.Errorf("update cred mask = %v", req.GetUpdateMask().GetPaths())
			}
			return &maatv1.UpdateCredentialResponse{Credential: &maatv1.Credential{Id: req.GetCredentialId(), Name: req.GetName()}}, nil
		},
		rotateCred: func(req *maatv1.RotateCredentialKeyRequest) (*maatv1.RotateCredentialKeyResponse, error) {
			seenProjects = append(seenProjects, req.GetProjectId())
			return &maatv1.RotateCredentialKeyResponse{Credential: &maatv1.Credential{Id: req.GetCredentialId(), KeyHint: "9999"}}, nil
		},
		testCred: func(req *maatv1.TestCredentialRequest) (*maatv1.TestCredentialResponse, error) {
			return &maatv1.TestCredentialResponse{Ok: true, StatusCode: 200, LatencyMs: 42, Method: "models"}, nil
		},
		deleteCred: func(req *maatv1.DeleteCredentialRequest) (*maatv1.DeleteCredentialResponse, error) {
			seenProjects = append(seenProjects, req.GetProjectId())
			return &maatv1.DeleteCredentialResponse{}, nil
		},
		createModel: func(req *maatv1.CreateModelAliasRequest) (*maatv1.CreateModelAliasResponse, error) {
			seenProjects = append(seenProjects, req.GetProjectId())
			a := req.GetModelAlias()
			a.Id, a.ProjectId = "mdl_1", req.GetProjectId()
			return &maatv1.CreateModelAliasResponse{ModelAlias: a}, nil
		},
		getModel: func(req *maatv1.GetModelAliasRequest) (*maatv1.GetModelAliasResponse, error) {
			seenProjects = append(seenProjects, req.GetProjectId())
			return &maatv1.GetModelAliasResponse{ModelAlias: &maatv1.ModelAlias{Id: req.GetModelAliasId(), Alias: "gpt-4o"}}, nil
		},
		listModels: func(req *maatv1.ListModelAliasesRequest) (*maatv1.ListModelAliasesResponse, error) {
			seenProjects = append(seenProjects, req.GetProjectId())
			return &maatv1.ListModelAliasesResponse{ModelAliases: []*maatv1.ModelAlias{{Id: "mdl_1", Alias: "gpt-4o"}}}, nil
		},
		updateModel: func(req *maatv1.UpdateModelAliasRequest) (*maatv1.UpdateModelAliasResponse, error) {
			if !slices.Equal(req.GetUpdateMask().GetPaths(), []string{"display_name", "params"}) {
				t.Errorf("update model mask = %v", req.GetUpdateMask().GetPaths())
			}
			return &maatv1.UpdateModelAliasResponse{ModelAlias: req.GetModelAlias()}, nil
		},
		deleteModel: func(req *maatv1.DeleteModelAliasRequest) (*maatv1.DeleteModelAliasResponse, error) {
			seenProjects = append(seenProjects, req.GetProjectId())
			return &maatv1.DeleteModelAliasResponse{}, nil
		},
		listAvailMod: func(req *maatv1.ListModelsRequest) (*maatv1.ListModelsResponse, error) {
			seenProjects = append(seenProjects, req.GetProjectId())
			return &maatv1.ListModelsResponse{Models: []*maatv1.Model{{Alias: "gpt-4o", ContextWindow: 128000}}}, nil
		},
	}

	orgClient := newTestClient(t, f)
	prjClient := orgClient.WithProject("prj_tenant")
	ctx := context.Background()

	cred, err := prjClient.Credentials.Create(ctx, CreateCredentialParams{
		Name: "openai", BaseURL: "https://api.example.com/v1", APIKey: "sk-abcd", ExtraHeaders: map[string]string{"X-Org": "1"},
	})
	if err != nil || cred.ID != "crd_1" || cred.Status != CredentialActive || cred.KeyHint != "abcd" {
		t.Fatalf("Create cred = %+v, %v", cred, err)
	}
	if got, err := prjClient.Credentials.Get(ctx, "crd_1"); err != nil || got.ID != "crd_1" {
		t.Fatalf("Get cred = %+v, %v", got, err)
	}
	for c, err := range prjClient.Credentials.List(ctx, ListCredentialsParams{}) {
		if err != nil || c.ID != "crd_1" {
			t.Fatalf("List creds = %+v, %v", c, err)
		}
	}
	newName := "openai-prod"
	emptyHdrs := map[string]string{}
	if _, err := prjClient.Credentials.Update(ctx, UpdateCredentialParams{
		CredentialID: "crd_1", Name: &newName, ExtraHeaders: &emptyHdrs,
	}); err != nil {
		t.Fatal(err)
	}
	if rot, err := prjClient.Credentials.RotateKey(ctx, "crd_1", "sk-9999"); err != nil || rot.KeyHint != "9999" {
		t.Fatalf("RotateKey = %+v, %v", rot, err)
	}
	if probe, err := prjClient.Credentials.Test(ctx, TestCredentialParams{CredentialID: "crd_1"}); err != nil || !probe.OK || probe.Method != "models" {
		t.Fatalf("Test = %+v, %v", probe, err)
	}

	temp := 0.2
	alias, err := prjClient.Models.Create(ctx, CreateModelAliasParams{
		Alias: "gpt-4o", DisplayName: "GPT-4o", CredentialID: "crd_1", UpstreamModel: "gpt-4o",
		Capabilities:  Capabilities{Tools: true, StreamUsage: true},
		Params:        ModelParams{Temperature: &temp, ReasoningEffort: ReasoningMedium, ExtraBody: map[string]any{"seed": 42}},
		ContextWindow: 128000, MaxOutputTokens: 16384,
	})
	if err != nil || alias.ID != "mdl_1" || alias.Params.ReasoningEffort != ReasoningMedium || alias.Params.ExtraBody["seed"] != float64(42) {
		t.Fatalf("Create model = %+v, %v", alias, err)
	}
	if got, err := prjClient.Models.Get(ctx, "mdl_1"); err != nil || got.Alias != "gpt-4o" {
		t.Fatalf("Get model = %+v, %v", got, err)
	}
	for m, err := range prjClient.Models.List(ctx, ListModelAliasesParams{}) {
		if err != nil || m.Alias != "gpt-4o" {
			t.Fatalf("List models = %+v, %v", m, err)
		}
	}
	disp := "GPT-4o Updated"
	if _, err := prjClient.Models.Update(ctx, UpdateModelAliasParams{
		ID: "mdl_1", DisplayName: &disp, Params: &ModelParams{ReasoningEffort: ReasoningHigh},
	}); err != nil {
		t.Fatal(err)
	}
	for m, err := range prjClient.Models.ListAvailable(ctx, ListModelsParams{}) {
		if err != nil || m.Alias != "gpt-4o" || m.ContextWindow != 128000 {
			t.Fatalf("ListAvailable = %+v, %v", m, err)
		}
	}
	if err := prjClient.Models.Delete(ctx, "mdl_1"); err != nil {
		t.Fatal(err)
	}
	if err := prjClient.Credentials.Delete(ctx, "crd_1"); err != nil {
		t.Fatal(err)
	}
	for _, p := range seenProjects {
		if p != "prj_tenant" {
			t.Fatalf("expected project_id prj_tenant on every call, got %v", seenProjects)
		}
	}
}

func TestAgentsAndEnsureAgentVersionIdempotency(t *testing.T) {
	var (
		currentVer uint32
		versions   []*maatv1.AgentVersion
		creates    int
	)
	f := &fakeBackend{
		createAgent: func(req *maatv1.CreateAgentRequest) (*maatv1.CreateAgentResponse, error) {
			return &maatv1.CreateAgentResponse{
				Agent: &maatv1.Agent{Id: "agt_1", ProjectId: req.GetProjectId(), Name: req.GetName()},
			}, nil
		},
		getAgent: func(req *maatv1.GetAgentRequest) (*maatv1.GetAgentResponse, error) {
			return &maatv1.GetAgentResponse{Agent: &maatv1.Agent{Id: req.GetAgentId(), ProjectId: req.GetProjectId(), CurrentVersion: currentVer}}, nil
		},
		listAgents: func(req *maatv1.ListAgentsRequest) (*maatv1.ListAgentsResponse, error) {
			return &maatv1.ListAgentsResponse{Agents: []*maatv1.Agent{{Id: "agt_1", ProjectId: req.GetProjectId()}}}, nil
		},
		getAgentVer: func(req *maatv1.GetAgentVersionRequest) (*maatv1.GetAgentVersionResponse, error) {
			if currentVer == 0 {
				return nil, maatErrDetail(connect.CodeFailedPrecondition, "agent_has_no_version", "agent has no version yet")
			}
			v := req.GetVersion()
			if v == 0 {
				v = currentVer
			}
			return &maatv1.GetAgentVersionResponse{Version: versions[v-1]}, nil
		},
		createAgentVer: func(req *maatv1.CreateAgentVersionRequest) (*maatv1.CreateAgentVersionResponse, error) {
			creates++
			spec := req.GetSpec()
			// 模拟服务端 Normalize：补齐默认 harness="builtin" 与 subagent model="inherit"。
			if spec.Harness == "" {
				spec.Harness = "builtin"
			}
			for _, sa := range spec.Subagents {
				if sa.Model == "" {
					sa.Model = "inherit"
				}
			}
			v := &maatv1.AgentVersion{AgentId: req.GetAgentId(), Version: uint32(len(versions) + 1), Spec: spec}
			versions = append(versions, v)
			if req.GetSetCurrent() || currentVer == 0 {
				currentVer = v.Version
			}
			return &maatv1.CreateAgentVersionResponse{
				Version: v,
				Agent:   &maatv1.Agent{Id: req.GetAgentId(), ProjectId: req.GetProjectId(), CurrentVersion: currentVer},
			}, nil
		},
		listAgentVers: func(*maatv1.ListAgentVersionsRequest) (*maatv1.ListAgentVersionsResponse, error) {
			return &maatv1.ListAgentVersionsResponse{Versions: versions}, nil
		},
		setCurrentVer: func(req *maatv1.SetCurrentVersionRequest) (*maatv1.SetCurrentVersionResponse, error) {
			currentVer = req.GetVersion()
			return &maatv1.SetCurrentVersionResponse{Agent: &maatv1.Agent{Id: req.GetAgentId(), CurrentVersion: currentVer}}, nil
		},
		archiveAgent: func(req *maatv1.ArchiveAgentRequest) (*maatv1.ArchiveAgentResponse, error) {
			return &maatv1.ArchiveAgentResponse{Agent: &maatv1.Agent{Id: req.GetAgentId(), ArchivedAt: timestamppb.Now()}}, nil
		},
		unarchiveAgent: func(req *maatv1.UnarchiveAgentRequest) (*maatv1.UnarchiveAgentResponse, error) {
			return &maatv1.UnarchiveAgentResponse{Agent: &maatv1.Agent{Id: req.GetAgentId()}}, nil
		},
	}

	c := newTestClient(t, f).WithProject("prj_1")
	ctx := context.Background()

	created, err := c.Agents.Create(ctx, CreateAgentParams{Name: "assistant"})
	if err != nil || created.Agent.ID != "agt_1" {
		t.Fatalf("Create = %+v, %v", created, err)
	}

	zeroTimeout := time.Duration(0)
	specV1 := AgentVersionSpec{
		SystemPrompt:      "You are helpful.",
		DefaultModelAlias: "gpt-4o",
		Limits:            &Limits{MaxStepsPerRun: 30, PendingToolTimeout: &zeroTimeout},
		SubAgents:         []SubAgentSpec{{Name: "worker", SystemPrompt: "work"}},
	}

	// 1. 尚无版本 → 自动创建 v1（Created=true）。
	r1, err := c.Agents.EnsureAgentVersion(ctx, EnsureAgentVersionParams{AgentID: "agt_1", Spec: specV1})
	if err != nil || !r1.Created || r1.Version.Version != 1 || creates != 1 {
		t.Fatalf("Ensure v1 = %+v, creates=%d, err=%v", r1, creates, err)
	}
	if r1.Version.Spec.Limits == nil || r1.Version.Spec.Limits.PendingToolTimeout == nil || *r1.Version.Spec.Limits.PendingToolTimeout != 0 {
		t.Fatalf("PendingToolTimeout pointer not preserved: %+v", r1.Version.Spec.Limits)
	}

	// 2. 再次以相同规格调用（即使未填 Harness="builtin" / SubAgent.Model="inherit"）→ 不升版（Created=false）。
	r2, err := c.Agents.EnsureAgentVersion(ctx, EnsureAgentVersionParams{AgentID: "agt_1", Spec: specV1})
	if err != nil || r2.Created || r2.Version.Version != 1 || creates != 1 {
		t.Fatalf("Ensure idempotent = %+v, creates=%d, err=%v", r2, creates, err)
	}

	// 3. 显式传入与服务端默认值等价的字段（ValidateToolArgs=true、Harness="builtin"、Model="inherit"）→ 仍不升版。
	validateTrue := true
	specEquiv := specV1
	specEquiv.Harness = "builtin"
	specEquiv.ValidateToolArgs = &validateTrue
	specEquiv.SubAgents = []SubAgentSpec{{Name: "worker", SystemPrompt: "work", Model: "inherit"}}
	r3, err := c.Agents.EnsureAgentVersion(ctx, EnsureAgentVersionParams{AgentID: "agt_1", Spec: specEquiv})
	if err != nil || r3.Created || creates != 1 {
		t.Fatalf("Ensure equivalent = %+v, creates=%d, err=%v", r3, creates, err)
	}

	// 4. 修改 SystemPrompt → 创建 v2 并设为当前版本（Created=true）。
	specV2 := specV1
	specV2.SystemPrompt = "You are concise."
	r4, err := c.Agents.EnsureAgentVersion(ctx, EnsureAgentVersionParams{AgentID: "agt_1", Spec: specV2})
	if err != nil || !r4.Created || r4.Version.Version != 2 || creates != 2 {
		t.Fatalf("Ensure v2 = %+v, creates=%d, err=%v", r4, creates, err)
	}

	// 验证 ListVersions / SetCurrentVersion / Archive / Unarchive / Get / List。
	var verNums []uint32
	for v, err := range c.Agents.ListVersions(ctx, "agt_1", ListAgentVersionsParams{}) {
		if err != nil {
			t.Fatal(err)
		}
		verNums = append(verNums, v.Version)
	}
	if !slices.Equal(verNums, []uint32{1, 2}) {
		t.Fatalf("ListVersions = %v", verNums)
	}
	if a, err := c.Agents.SetCurrentVersion(ctx, "agt_1", 1); err != nil || a.CurrentVersion != 1 {
		t.Fatalf("SetCurrentVersion = %+v, %v", a, err)
	}
	if a, err := c.Agents.Archive(ctx, "agt_1"); err != nil || a.ArchivedAt == nil {
		t.Fatalf("Archive = %+v, %v", a, err)
	}
	if a, err := c.Agents.Unarchive(ctx, "agt_1"); err != nil || a.ArchivedAt != nil {
		t.Fatalf("Unarchive = %+v, %v", a, err)
	}
	if a, err := c.Agents.Get(ctx, "agt_1"); err != nil || a.ID != "agt_1" {
		t.Fatalf("Get = %+v, %v", a, err)
	}
	for a, err := range c.Agents.List(ctx, ListAgentsParams{}) {
		if err != nil || a.ID != "agt_1" {
			t.Fatalf("List = %+v, %v", a, err)
		}
	}
}

func TestApiKeysProjectAndOrgScoped(t *testing.T) {
	var createReqs []*maatv1.CreateApiKeyRequest
	var listReqs []*maatv1.ListApiKeysRequest
	var revokeReqs []*maatv1.RevokeApiKeyRequest
	f := &fakeBackend{
		createAPIKey: func(req *maatv1.CreateApiKeyRequest) (*maatv1.CreateApiKeyResponse, error) {
			createReqs = append(createReqs, req)
			return &maatv1.CreateApiKeyResponse{
				ApiKey:    &maatv1.ApiKey{Id: "key_1", OrgId: req.GetOrgId(), ProjectId: req.GetProjectId(), Name: req.GetName(), Scopes: req.GetScopes()},
				Plaintext: "maat_live_12345678_secret",
			}, nil
		},
		listAPIKeys: func(req *maatv1.ListApiKeysRequest) (*maatv1.ListApiKeysResponse, error) {
			listReqs = append(listReqs, req)
			return &maatv1.ListApiKeysResponse{
				ApiKeys: []*maatv1.ApiKey{{Id: "key_1", OrgId: req.GetOrgId(), ProjectId: req.GetProjectId()}},
			}, nil
		},
		revokeAPIKey: func(req *maatv1.RevokeApiKeyRequest) (*maatv1.RevokeApiKeyResponse, error) {
			revokeReqs = append(revokeReqs, req)
			return &maatv1.RevokeApiKeyResponse{
				ApiKey: &maatv1.ApiKey{Id: req.GetApiKeyId(), OrgId: req.GetOrgId(), ProjectId: req.GetProjectId(), RevokedAt: timestamppb.Now()},
			}, nil
		},
	}

	c := newTestClient(t, f).WithProject("prj_default")
	ctx := context.Background()

	// 1. 仅传 OrgID（即使 Client 绑定了默认项目）→ 操作组织级 Service Key（project_id 必须为空！）。
	orgRes, err := c.ApiKeys.Create(ctx, CreateAPIKeyParams{OrgID: "org_1", Name: "svc", Scopes: []string{"org:admin"}})
	if err != nil || orgRes.Plaintext == "" || createReqs[0].GetOrgId() != "org_1" || createReqs[0].GetProjectId() != "" {
		t.Fatalf("create org key = %+v, req=%v, err=%v", orgRes, createReqs[0], err)
	}
	for k, err := range c.ApiKeys.List(ctx, ListAPIKeysParams{OrgID: "org_1"}) {
		if err != nil || k.ID != "key_1" {
			t.Fatalf("list org keys = %+v, %v", k, err)
		}
	}
	if listReqs[0].GetOrgId() != "org_1" || listReqs[0].GetProjectId() != "" {
		t.Fatalf("list org key req = %v", listReqs[0])
	}
	if rev, err := c.ApiKeys.Revoke(ctx, RevokeAPIKeyParams{OrgID: "org_1", APIKeyID: "key_1"}); err != nil || rev.RevokedAt == nil ||
		revokeReqs[0].GetOrgId() != "org_1" || revokeReqs[0].GetProjectId() != "" {
		t.Fatalf("revoke org key = %+v, req=%v, err=%v", rev, revokeReqs[0], err)
	}

	// 2. 都不传 → 回退到 Client 的默认项目 prj_default。
	if _, err := c.ApiKeys.Create(ctx, CreateAPIKeyParams{Name: "runner", Scopes: []string{"sessions:write"}}); err != nil {
		t.Fatal(err)
	}
	if createReqs[1].GetProjectId() != "prj_default" || createReqs[1].GetOrgId() != "" {
		t.Fatalf("default project key req = %v", createReqs[1])
	}
}

func TestOrgScopedClientPropagatesProjectIDAcrossDataPlane(t *testing.T) {
	var (
		createPrj, getPrj, listPrj, sendPrj, histPrj, claimPrj, submitPrj string
	)
	submitted := make(chan struct{})
	f := &fakeBackend{
		create: func(req *maatv1.CreateSessionRequest) (*maatv1.CreateSessionResponse, error) {
			createPrj = req.GetProjectId()
			return &maatv1.CreateSessionResponse{Session: &maatv1.Session{
				Id: "ses_1", ProjectId: req.GetProjectId(), PrimaryThreadId: "thr_1",
			}}, nil
		},
		get: func(req *maatv1.GetSessionRequest) (*maatv1.GetSessionResponse, error) {
			getPrj = req.GetProjectId()
			return &maatv1.GetSessionResponse{Session: &maatv1.Session{
				Id: req.GetSessionId(), ProjectId: req.GetProjectId(), PrimaryThreadId: "thr_1",
			}}, nil
		},
		list: func(req *maatv1.ListSessionsRequest) (*maatv1.ListSessionsResponse, error) {
			listPrj = req.GetProjectId()
			return &maatv1.ListSessionsResponse{}, nil
		},
		send: func(req *maatv1.SendMessageRequest) (*maatv1.SendMessageResponse, error) {
			sendPrj = req.GetProjectId()
			return &maatv1.SendMessageResponse{RunId: "run_1", MessageId: "msg_1", Delivery: maatv1.Delivery_DELIVERY_NEW_RUN}, nil
		},
		listEvents: func(req *maatv1.ListSessionEventsRequest) (*maatv1.ListSessionEventsResponse, error) {
			histPrj = req.GetProjectId()
			return &maatv1.ListSessionEventsResponse{}, nil
		},
		claim: func(req *maatv1.ClaimToolCallRequest) (*maatv1.ClaimToolCallResponse, error) {
			claimPrj = req.GetProjectId()
			return &maatv1.ClaimToolCallResponse{
				ToolCall: &maatv1.ToolCall{Id: req.GetToolCallId(), Name: "ping"}, LeaseToken: "tok",
			}, nil
		},
		submit: func(req *maatv1.SubmitToolResultRequest) (*maatv1.SubmitToolResultResponse, error) {
			submitPrj = req.GetProjectId()
			close(submitted)
			return &maatv1.SubmitToolResultResponse{ToolCall: &maatv1.ToolCall{Id: req.GetToolCallId()}}, nil
		},
		conns: []func(ctx context.Context, st *connect.ServerStream[maatv1.StreamSessionEventsResponse]) error{
			func(ctx context.Context, st *connect.ServerStream[maatv1.StreamSessionEventsResponse]) error {
				if err := send(st, "t1", toolCall(1, "run_1", "tc_1", "ping", map[string]any{}, 1)); err != nil {
					return err
				}
				select {
				case <-submitted:
				case <-ctx.Done():
					return ctx.Err()
				}
				return send(st, "t2", runCompleted(2, "run_1"))
			},
		},
	}

	orgClient := newTestClient(t, f)
	ctx := context.Background()

	// 1. 仅在 CreateSessionParams 中显式传 ProjectID → 返回的 Session 与 Run 自动携带该 ProjectID 到 Send / Stream / ToolService / History。
	ping := NewTool("ping", "ping", SchemaFor[struct{}](), func(_ context.Context, _ struct{}) (string, error) {
		return "pong", nil
	})
	s, err := orgClient.Sessions.Create(ctx, CreateSessionParams{ProjectID: "prj_explicit", Agent: "agt_1", Tools: []Tool{ping}})
	if err != nil {
		t.Fatal(err)
	}
	run, err := s.Send(ctx, "hi")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	for _, err := range s.History(ctx, 0) {
		if err != nil {
			t.Fatal(err)
		}
	}

	// 2. 通过 WithProject 派生的客户端调用 Sessions.Get / List。
	prjClient := orgClient.WithProject("prj_scoped")
	if _, err := prjClient.Sessions.Get(ctx, "ses_1"); err != nil {
		t.Fatal(err)
	}
	for _, err := range prjClient.Sessions.List(ctx, ListSessionsParams{}) {
		if err != nil {
			t.Fatal(err)
		}
	}

	if createPrj != "prj_explicit" || sendPrj != "prj_explicit" || histPrj != "prj_explicit" ||
		claimPrj != "prj_explicit" || submitPrj != "prj_explicit" || f.streams()[0].GetProjectId() != "prj_explicit" {
		t.Fatalf("explicit project_id propagation failed: create=%q send=%q hist=%q claim=%q submit=%q stream=%q",
			createPrj, sendPrj, histPrj, claimPrj, submitPrj, f.streams()[0].GetProjectId())
	}
	if getPrj != "prj_scoped" || listPrj != "prj_scoped" {
		t.Fatalf("WithProject propagation failed: get=%q list=%q", getPrj, listPrj)
	}
}
