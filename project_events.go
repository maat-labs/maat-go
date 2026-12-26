package maat

import (
	"context"
	"errors"
	"iter"
	"time"

	"connectrpc.com/connect"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
)

// Events 提供项目级生命周期事件流的实时订阅与分页历史读取（P2-S2）。
type Events struct{ c *Client }

// ProjectEvent 是项目级生命周期事件流中的一条已提交事件（不含瞬时 delta/marker）。
type ProjectEvent struct {
	// ID 是项目事件流中的单调递增序号（可用于 AfterID 断点续传）。
	ID          uint64
	ProjectID   string
	SessionID   string
	Seq         uint64
	ThreadID    string
	RunID       string
	StepID      string
	Type        string
	Time        time.Time
	ResumeToken string
	// Raw 是底层原始事件（内嵌 *maatv1.Event，便于读取完整 payload 字段）。
	Raw RawEvent
}

func projectEventOf(pe *maatv1.ProjectEvent, token string) ProjectEvent {
	ev := pe.GetEvent()
	var at time.Time
	if ev.GetTime() != nil {
		at = ev.GetTime().AsTime()
	}
	return ProjectEvent{
		ID:          pe.GetId(),
		ProjectID:   pe.GetProjectId(),
		SessionID:   ev.GetSessionId(),
		Seq:         ev.GetSeq(),
		ThreadID:    ev.GetThreadId(),
		RunID:       ev.GetRunId(),
		StepID:      ev.GetStepId(),
		Type:        ev.GetType(),
		Time:        at,
		ResumeToken: token,
		Raw:         RawEvent{Event: ev, ResumeToken: token},
	}
}

// ProjectStreamOption 配置 Events.StreamProject。
type ProjectStreamOption func(*projectStreamOptions)

type projectStreamOptions struct {
	projectID   string
	afterID     uint64
	resumeToken string
	types       []string
}

// WithProjectID 指定订阅的目标项目 ID；为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
func WithProjectID(projectID string) ProjectStreamOption {
	return func(o *projectStreamOptions) { o.projectID = projectID }
}

// AfterID 从 id > n 的项目级生命周期事件开始订阅。
func AfterID(id uint64) ProjectStreamOption {
	return func(o *projectStreamOptions) { o.afterID = id }
}

// WithProjectResumeToken 从之前的续传位置（ProjectEvent.ResumeToken）继续订阅。
func WithProjectResumeToken(token string) ProjectStreamOption {
	return func(o *projectStreamOptions) { o.resumeToken = token }
}

// WithEventTypes 只订阅指定的生命周期事件类型，例如 "agent.tool_call"、"run.completed"。
func WithEventTypes(types ...string) ProjectStreamOption {
	return func(o *projectStreamOptions) { o.types = append(o.types, types...) }
}

// StreamProject 订阅项目级生命周期事件流，断线后自动携带最新 resume_token / after_id 续传，
// 并按 ID 严格去重，绝不产出瞬时 delta。只在 ctx 结束或遇到不可重试错误时退出。
func (e *Events) StreamProject(ctx context.Context, opts ...ProjectStreamOption) iter.Seq2[ProjectEvent, error] {
	var o projectStreamOptions
	for _, f := range opts {
		f(&o)
	}
	prj := e.c.projectID(o.projectID)
	return func(yield func(ProjectEvent, error) bool) {
		if e.c.err != nil {
			yield(ProjectEvent{}, e.c.err)
			return
		}
		token, lastID, failures := o.resumeToken, o.afterID, 0
		for {
			id := newRequestID()
			sctx, cancel := context.WithCancel(withRequestID(ctx, id))
			stream, err := e.c.events.StreamProjectEvents(sctx, connect.NewRequest(&maatv1.StreamProjectEventsRequest{
				ProjectId:   prj,
				ResumeToken: token,
				AfterId:     lastID,
				Types:       o.types,
			}))
			closing, stopped, received := false, false, 0
			if err == nil {
				for stream.Receive() {
					msg := stream.Msg()
					received++
					if t := msg.GetResumeToken(); t != "" {
						token = t
					}
					if ctrl := msg.GetControlEvent(); ctrl != nil {
						if ctrl.GetStreamHeartbeat().GetClosing() {
							closing = true
							break
						}
						failures = 0
						continue
					}
					pe := msg.GetProjectEvent()
					if pe == nil {
						continue
					}
					if pe.GetId() <= lastID {
						continue
					}
					lastID = pe.GetId()
					if !yield(projectEventOf(pe, msg.GetResumeToken()), nil) {
						stopped = true
						break
					}
					failures = 0
				}
				err = stream.Err()
				if t := stream.ResponseTrailer().Get(resumeTokenTrailer); t != "" {
					token = t
				}
				cancel()
				stream.Close()
			}
			cancel()
			switch {
			case stopped:
				return
			case ctx.Err() != nil:
				yield(ProjectEvent{}, ctx.Err())
				return
			case closing && received > 1:
				continue
			}
			if err != nil {
				err = toError(err, id)
				if me := (*MaatError)(nil); !errors.As(err, &me) || !me.Retryable {
					yield(ProjectEvent{}, err)
					return
				}
			}
			if sleep(ctx, e.c.cfg.reconnect.delay(failures)) != nil {
				yield(ProjectEvent{}, ctx.Err())
				return
			}
			failures++
		}
	}
}

// ListProjectEventsParams 是分页读取项目级生命周期事件的参数。
type ListProjectEventsParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID string
	AfterID   uint64
	Types     []string
	PageSize  uint32
}

// ListProject 分页读取 id > AfterID 的项目级生命周期事件，自动翻页。
func (e *Events) ListProject(ctx context.Context, p ListProjectEventsParams) iter.Seq2[ProjectEvent, error] {
	prj := e.c.projectID(p.ProjectID)
	pageSize := p.PageSize
	if pageSize == 0 {
		pageSize = historyPageSize
	}
	return func(yield func(ProjectEvent, error) bool) {
		token := ""
		for {
			var res *maatv1.ListProjectEventsResponse
			err := e.c.call(ctx, true, func(ctx context.Context) error {
				r, err := e.c.events.ListProjectEvents(ctx, connect.NewRequest(&maatv1.ListProjectEventsRequest{
					ProjectId: prj,
					AfterId:   p.AfterID,
					Page:      &maatv1.PageRequest{PageSize: pageSize, PageToken: token},
					Types:     p.Types,
				}))
				if err != nil {
					return err
				}
				res = r.Msg
				return nil
			})
			if err != nil {
				yield(ProjectEvent{}, err)
				return
			}
			for _, pe := range res.GetEvents() {
				if !yield(projectEventOf(pe, ""), nil) {
					return
				}
			}
			if token = res.GetPage().GetNextPageToken(); token == "" {
				return
			}
		}
	}
}
