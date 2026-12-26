package maat

import (
	"context"
	"iter"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
)

// Projects 管理组织下的项目（P2-S1）。
type Projects struct{ c *Client }

// ProjectQuotas 是项目配额覆盖；0 表示使用平台默认值。
type ProjectQuotas struct {
	MaxRunningSessions uint32
	RateLimitRPS       uint32
	RateLimitBurst     uint32
}

// RetentionPolicy 是项目的数据保留策略；0 表示使用平台默认值。
type RetentionPolicy struct {
	ArchiveAfter time.Duration
	PurgeAfter   time.Duration
}

// Project 是资源归属单元。
type Project struct {
	ID        string
	OrgID     string
	Name      string
	Slug      string
	Quotas    ProjectQuotas
	Retention RetentionPolicy
	CreatedAt time.Time
	UpdatedAt time.Time
}

func projectOf(p *maatv1.Project) *Project {
	out := &Project{
		ID: p.GetId(), OrgID: p.GetOrgId(), Name: p.GetName(), Slug: p.GetSlug(),
		CreatedAt: p.GetCreatedAt().AsTime(), UpdatedAt: p.GetUpdatedAt().AsTime(),
	}
	if q := p.GetQuotas(); q != nil {
		out.Quotas = ProjectQuotas{
			MaxRunningSessions: q.GetMaxRunningSessions(), RateLimitRPS: q.GetRateLimitRps(), RateLimitBurst: q.GetRateLimitBurst(),
		}
	}
	if r := p.GetRetention(); r != nil {
		out.Retention = RetentionPolicy{
			ArchiveAfter: r.GetArchiveAfter().AsDuration(), PurgeAfter: r.GetPurgeAfter().AsDuration(),
		}
	}
	return out
}

// CreateProjectParams 是创建项目的参数。
type CreateProjectParams struct {
	// OrgID 为空时由服务端取 API Key 所属组织。
	OrgID string
	Name  string
	Slug  string
}

// Create 在组织中创建项目。要求组织级 Service Key（org:projects:write 或 org:admin）。
func (ps *Projects) Create(ctx context.Context, p CreateProjectParams) (*Project, error) {
	var res *maatv1.CreateProjectResponse
	err := ps.c.call(ctx, false, func(ctx context.Context) error {
		r, err := ps.c.projects.CreateProject(ctx, connect.NewRequest(&maatv1.CreateProjectRequest{
			OrgId: p.OrgID, Name: p.Name, Slug: p.Slug,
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
	return projectOf(res.GetProject()), nil
}

// Get 读取项目。id 为空时回退为 Client 的默认项目（WithProject）。
func (ps *Projects) Get(ctx context.Context, id string) (*Project, error) {
	prj := ps.c.projectID(id)
	var res *maatv1.GetProjectResponse
	err := ps.c.call(ctx, true, func(ctx context.Context) error {
		r, err := ps.c.projects.GetProject(ctx, connect.NewRequest(&maatv1.GetProjectRequest{ProjectId: prj}))
		if err != nil {
			return err
		}
		res = r.Msg
		return nil
	})
	if err != nil {
		return nil, err
	}
	return projectOf(res.GetProject()), nil
}

// ListProjectsParams 是列出项目的参数。
type ListProjectsParams struct {
	// OrgID 为空时由服务端取 API Key 所属组织。
	OrgID string
	// PageSize 是每次请求的条数；0 表示使用平台默认值。
	PageSize uint32
}

// List 列出组织下当前调用者可见的项目，自动翻页。
func (ps *Projects) List(ctx context.Context, p ListProjectsParams) iter.Seq2[*Project, error] {
	return func(yield func(*Project, error) bool) {
		token := ""
		for {
			var res *maatv1.ListProjectsResponse
			err := ps.c.call(ctx, true, func(ctx context.Context) error {
				r, err := ps.c.projects.ListProjects(ctx, connect.NewRequest(&maatv1.ListProjectsRequest{
					OrgId: p.OrgID, Page: &maatv1.PageRequest{PageSize: p.PageSize, PageToken: token},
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
			for _, pr := range res.GetProjects() {
				if !yield(projectOf(pr), nil) {
					return
				}
			}
			if token = res.GetPage().GetNextPageToken(); token == "" {
				return
			}
		}
	}
}

// UpdateProjectParams 是更新项目设置的参数；非 nil 字段会加入 update_mask。
type UpdateProjectParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject）。
	ProjectID string
	Name      *string
	Quotas    *ProjectQuotas
	Retention *RetentionPolicy
}

// Update 修改项目设置（name、quotas、retention）。
func (ps *Projects) Update(ctx context.Context, p UpdateProjectParams) (*Project, error) {
	prj := &maatv1.Project{Id: ps.c.projectID(p.ProjectID)}
	var paths []string
	if p.Name != nil {
		prj.Name = *p.Name
		paths = append(paths, "name")
	}
	if p.Quotas != nil {
		prj.Quotas = &maatv1.ProjectQuotas{
			MaxRunningSessions: p.Quotas.MaxRunningSessions, RateLimitRps: p.Quotas.RateLimitRPS, RateLimitBurst: p.Quotas.RateLimitBurst,
		}
		paths = append(paths, "quotas")
	}
	if p.Retention != nil {
		ret := &maatv1.RetentionPolicy{}
		if p.Retention.ArchiveAfter != 0 {
			ret.ArchiveAfter = durationpb.New(p.Retention.ArchiveAfter)
		}
		if p.Retention.PurgeAfter != 0 {
			ret.PurgeAfter = durationpb.New(p.Retention.PurgeAfter)
		}
		prj.Retention = ret
		paths = append(paths, "retention")
	}
	var res *maatv1.UpdateProjectResponse
	err := ps.c.call(ctx, false, func(ctx context.Context) error {
		r, err := ps.c.projects.UpdateProject(ctx, connect.NewRequest(&maatv1.UpdateProjectRequest{
			Project: prj, UpdateMask: &fieldmaskpb.FieldMask{Paths: paths},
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
	return projectOf(res.GetProject()), nil
}

// Delete 删除项目（不可撤销）；confirmSlug 必须与项目 slug 一致。
// id 为空时回退为 Client 的默认项目（WithProject）。
func (ps *Projects) Delete(ctx context.Context, id, confirmSlug string) error {
	prj := ps.c.projectID(id)
	return ps.c.call(ctx, false, func(ctx context.Context) error {
		_, err := ps.c.projects.DeleteProject(ctx, connect.NewRequest(&maatv1.DeleteProjectRequest{
			ProjectId: prj, ConfirmSlug: confirmSlug,
		}))
		return err
	})
}
