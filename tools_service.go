package maat

import (
	"context"
	"encoding/json"
	"iter"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
)

// Tools 提供工具调用的显式认领、续约、回传（含隐式认领）与挂起列表查询（P2-S4）。
//
// 典型场景是人工审批或异步外部回调：结合 Executor.WithToolPolicy / WithToolPolicy 返回 DispatchDefer，
// 让需要审批的工具调用以 pending 状态挂起（不占用租约），待审批完成或进程重启后，
// 任意进程通过 c.Tools.SubmitResult(ctx, toolCallID, result)（不传 lease_token 即隐式认领）回传结果即可恢复 Run。
type Tools struct{ c *Client }

// ToolCallKind 区分由调用方执行（client）还是由平台执行（platform，例如 spawn_agent）。
type ToolCallKind string

// 工具调用类型。
const (
	ToolCallKindClient   ToolCallKind = "client"
	ToolCallKindPlatform ToolCallKind = "platform"
)

// ToolCallInfo 是工具调用的公开视图（不含租约 token）。
type ToolCallInfo struct {
	ID          string
	SessionID   string
	ThreadID    string
	RunID       string
	StepID      string
	Ordinal     uint32
	ModelCallID string
	Name        string
	Kind        ToolCallKind
	// Args 是内联参数（≤ 64KB 时有值）；更大的参数只给 ArgsRef（Claim 时返回完整参数）。
	Args            map[string]any
	ArgsRef         string
	Idempotent      bool
	Status          ToolCallStatus
	ExecutorID      string
	LeaseExpiresAt  time.Time
	DispatchAttempt uint32
	ResultRef       string
	IsError         bool
	FailureReason   string
	ThreadPath      []string
	Traceparent     string
	CreatedAt       time.Time
	CompletedAt     time.Time
}

func toolCallInfoOf(tc *maatv1.ToolCall) ToolCallInfo {
	if tc == nil {
		return ToolCallInfo{}
	}
	out := ToolCallInfo{
		ID:              tc.GetId(),
		SessionID:       tc.GetSessionId(),
		ThreadID:        tc.GetThreadId(),
		RunID:           tc.GetRunId(),
		StepID:          tc.GetStepId(),
		Ordinal:         tc.GetOrdinal(),
		ModelCallID:     tc.GetModelCallId(),
		Name:            tc.GetName(),
		Kind:            enumOf[ToolCallKind](tc.GetKind(), "TOOL_CALL_KIND_"),
		ArgsRef:         tc.GetArgsRef(),
		Idempotent:      tc.GetIdempotent(),
		Status:          enumOf[ToolCallStatus](tc.GetStatus(), "TOOL_CALL_STATUS_"),
		ExecutorID:      tc.GetExecutorId(),
		DispatchAttempt: tc.GetDispatchAttempt(),
		ResultRef:       tc.GetResultRef(),
		IsError:         tc.GetIsError(),
		FailureReason:   tc.GetFailureReason(),
		ThreadPath:      append([]string(nil), tc.GetThreadPath()...),
		Traceparent:     tc.GetTraceparent(),
	}
	if args := tc.GetArgs(); args != nil {
		out.Args = args.AsMap()
	}
	if ts := tc.GetLeaseExpiresAt(); ts != nil {
		out.LeaseExpiresAt = ts.AsTime()
	}
	if ts := tc.GetCreatedAt(); ts != nil {
		out.CreatedAt = ts.AsTime()
	}
	if ts := tc.GetCompletedAt(); ts != nil {
		out.CompletedAt = ts.AsTime()
	}
	return out
}

// ClaimedToolCall 是 Claim 返回的认领结果，包含租约 token 与完整参数。
type ClaimedToolCall struct {
	ToolCall       ToolCallInfo
	LeaseToken     string
	LeaseExpiresAt time.Time
	Args           map[string]any
	RawArgs        json.RawMessage
}

// ClaimOption 配置 Tools.Claim。
type ClaimOption func(*claimOptions)

type claimOptions struct {
	projectID  string
	lease      time.Duration
	executorID string
}

// WithClaimProject 指定目标项目 ID；为空时使用 Client 的默认项目（WithProject）。
func WithClaimProject(projectID string) ClaimOption {
	return func(o *claimOptions) { o.projectID = projectID }
}

// WithClaimLease 指定租约时长（服务端范围 [10s, 600s]）；不设置时使用 Client 的默认租约。
func WithClaimLease(d time.Duration) ClaimOption {
	return func(o *claimOptions) { o.lease = d }
}

// WithClaimExecutorID 指定认领者标识（exe_ 前缀）；不设置时使用 Client 自动生成的 executorID。
func WithClaimExecutorID(executorID string) ClaimOption {
	return func(o *claimOptions) { o.executorID = executorID }
}

// Claim 显式认领一个 pending 的工具调用（pending → claimed），返回租约 token 与完整参数。
func (t *Tools) Claim(ctx context.Context, toolCallID string, opts ...ClaimOption) (*ClaimedToolCall, error) {
	var o claimOptions
	for _, f := range opts {
		f(&o)
	}
	execID := o.executorID
	if execID == "" {
		execID = t.c.executorID
	}
	leaseSec := t.c.cfg.leaseSeconds()
	if o.lease > 0 {
		leaseSec = uint32(o.lease / time.Second)
	}
	var res *maatv1.ClaimToolCallResponse
	err := t.c.call(ctx, true, func(ctx context.Context) error {
		r, err := t.c.tools.ClaimToolCall(ctx, connect.NewRequest(&maatv1.ClaimToolCallRequest{
			ProjectId:    t.c.projectID(o.projectID),
			ToolCallId:   toolCallID,
			ExecutorId:   execID,
			LeaseSeconds: leaseSec,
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
	out := &ClaimedToolCall{
		ToolCall:   toolCallInfoOf(res.GetToolCall()),
		LeaseToken: res.GetLeaseToken(),
	}
	if ts := res.GetLeaseExpiresAt(); ts != nil {
		out.LeaseExpiresAt = ts.AsTime()
	}
	if args := res.GetArgs(); args != nil {
		out.Args = args.AsMap()
		if b, err := protojson.Marshal(args); err == nil {
			out.RawArgs = b
		}
	}
	return out, nil
}

// RenewLeaseOption 配置 Tools.RenewLease。
type RenewLeaseOption func(*renewLeaseOptions)

type renewLeaseOptions struct {
	projectID string
	lease     time.Duration
}

// WithRenewProject 指定目标项目 ID；为空时使用 Client 的默认项目（WithProject）。
func WithRenewProject(projectID string) RenewLeaseOption {
	return func(o *renewLeaseOptions) { o.projectID = projectID }
}

// WithRenewLease 指定新的租约时长（服务端范围 [10s, 600s]）；不设置时使用 Client 的默认租约。
func WithRenewLease(d time.Duration) RenewLeaseOption {
	return func(o *renewLeaseOptions) { o.lease = d }
}

// RenewLease 为已认领的工具调用续约，返回新的租约到期时间。
func (t *Tools) RenewLease(ctx context.Context, toolCallID, leaseToken string, opts ...RenewLeaseOption) (time.Time, error) {
	var o renewLeaseOptions
	for _, f := range opts {
		f(&o)
	}
	leaseSec := t.c.cfg.leaseSeconds()
	if o.lease > 0 {
		leaseSec = uint32(o.lease / time.Second)
	}
	var res *maatv1.RenewToolCallLeaseResponse
	err := t.c.call(ctx, true, func(ctx context.Context) error {
		r, err := t.c.tools.RenewToolCallLease(ctx, connect.NewRequest(&maatv1.RenewToolCallLeaseRequest{
			ProjectId:    t.c.projectID(o.projectID),
			ToolCallId:   toolCallID,
			LeaseToken:   leaseToken,
			LeaseSeconds: leaseSec,
		}))
		if err != nil {
			return err
		}
		res = r.Msg
		return nil
	})
	if err != nil {
		return time.Time{}, err
	}
	if ts := res.GetLeaseExpiresAt(); ts != nil {
		return ts.AsTime(), nil
	}
	return time.Time{}, nil
}

// SubmitResultOption 配置 Tools.SubmitResult。
type SubmitResultOption func(*submitResultOptions)

type submitResultOptions struct {
	projectID        string
	leaseToken       string
	executorStateRef string
	executorID       string
}

// WithSubmitProject 指定目标项目 ID；为空时使用 Client 的默认项目（WithProject）。
func WithSubmitProject(projectID string) SubmitResultOption {
	return func(o *submitResultOptions) { o.projectID = projectID }
}

// WithLeaseToken 传入此前 Claim 获得的租约 token。不设置（空串）时服务端对 pending 调用执行隐式认领，
// 适合人工审批、异步回调或重启后由新进程直接回传结果。
func WithLeaseToken(token string) SubmitResultOption {
	return func(o *submitResultOptions) { o.leaseToken = token }
}

// WithExecutorStateRef 附加随结果记录在 checkpoint 上的不透明状态引用（≤ 1KB）。
func WithExecutorStateRef(ref string) SubmitResultOption {
	return func(o *submitResultOptions) { o.executorStateRef = ref }
}

// WithSubmitExecutorID 指定回传者标识（exe_ 前缀）；不设置时使用 Client 自动生成的 executorID。
func WithSubmitExecutorID(executorID string) SubmitResultOption {
	return func(o *submitResultOptions) { o.executorID = executorID }
}

// SubmitResult 回传工具调用结果。未传入 WithLeaseToken（即 lease_token 为空）且调用处于 pending 时，
// 服务端执行隐式认领并立即提交结果，使任意进程在重启后均可安全解决挂起的审批或异步工具调用。
func (t *Tools) SubmitResult(ctx context.Context, toolCallID string, result ToolResult, opts ...SubmitResultOption) (*ToolCallInfo, error) {
	var o submitResultOptions
	for _, f := range opts {
		f(&o)
	}
	if err := checkExecutorStateRef(o.executorStateRef); err != nil {
		return nil, err
	}
	pr, err := result.toProto()
	if err != nil {
		return nil, err
	}
	execID := o.executorID
	if execID == "" {
		execID = t.c.executorID
	}
	var res *maatv1.SubmitToolResultResponse
	err = t.c.call(ctx, true, func(ctx context.Context) error {
		r, err := t.c.tools.SubmitToolResult(ctx, connect.NewRequest(&maatv1.SubmitToolResultRequest{
			ProjectId:        t.c.projectID(o.projectID),
			ToolCallId:       toolCallID,
			LeaseToken:       o.leaseToken,
			Result:           pr,
			ExecutorStateRef: o.executorStateRef,
			ExecutorId:       execID,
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
	info := toolCallInfoOf(res.GetToolCall())
	return &info, nil
}

// SubmitResultItem 是 Tools.SubmitResults 批量回传中的单条请求。
type SubmitResultItem struct {
	ToolCallID       string
	Result           ToolResult
	LeaseToken       string
	ExecutorStateRef string
	ExecutorID       string
	ProjectID        string
}

// SubmitResultOutcome 是 Tools.SubmitResults 批量回传中单条的独立结果。
type SubmitResultOutcome struct {
	ToolCallID   string
	ToolCall     *ToolCallInfo
	ErrorCode    string
	ErrorMessage string
	ErrorReason  string
	Metadata     map[string]string
}

// OK 返回该条批量回传是否成功。
func (o SubmitResultOutcome) OK() bool { return o.ErrorCode == "" }

// SubmitResults 批量回传多条工具调用结果，服务端逐条独立判定。
// 任意单条的 LeaseToken 为空时按隐式认领处理。
func (t *Tools) SubmitResults(ctx context.Context, items ...SubmitResultItem) ([]SubmitResultOutcome, error) {
	reqs := make([]*maatv1.SubmitToolResultRequest, 0, len(items))
	reqProject := t.c.projectID("")
	for _, item := range items {
		if err := checkExecutorStateRef(item.ExecutorStateRef); err != nil {
			return nil, err
		}
		pr, err := item.Result.toProto()
		if err != nil {
			return nil, err
		}
		prj := t.c.projectID(item.ProjectID)
		if reqProject == "" && prj != "" {
			reqProject = prj
		}
		execID := item.ExecutorID
		if execID == "" {
			execID = t.c.executorID
		}
		reqs = append(reqs, &maatv1.SubmitToolResultRequest{
			ProjectId:        prj,
			ToolCallId:       item.ToolCallID,
			LeaseToken:       item.LeaseToken,
			Result:           pr,
			ExecutorStateRef: item.ExecutorStateRef,
			ExecutorId:       execID,
		})
	}
	var res *maatv1.SubmitToolResultsResponse
	err := t.c.call(ctx, true, func(ctx context.Context) error {
		r, err := t.c.tools.SubmitToolResults(ctx, connect.NewRequest(&maatv1.SubmitToolResultsRequest{
			ProjectId: reqProject,
			Results:   reqs,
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
	out := make([]SubmitResultOutcome, 0, len(res.GetOutcomes()))
	for _, o := range res.GetOutcomes() {
		item := SubmitResultOutcome{
			ToolCallID:   o.GetToolCallId(),
			ErrorCode:    o.GetErrorCode(),
			ErrorMessage: o.GetErrorMessage(),
		}
		if tc := o.GetToolCall(); tc != nil {
			info := toolCallInfoOf(tc)
			item.ToolCall = &info
		}
		if ei := o.GetErrorInfo(); ei != nil {
			item.ErrorReason = ei.GetReason()
			if len(ei.GetMetadata()) > 0 {
				item.Metadata = make(map[string]string, len(ei.GetMetadata()))
				for k, v := range ei.GetMetadata() {
					item.Metadata[k] = v
				}
			}
		}
		out = append(out, item)
	}
	return out, nil
}

// ListPendingToolsParams 是分页列出 pending / claimed 工具调用的参数。
type ListPendingToolsParams struct {
	// ProjectID 为空时使用 Client 的默认项目（WithProject），项目级 API Key 可留空。
	ProjectID string
	// SessionID 为空时列出项目内全部会话的挂起工具调用。
	SessionID string
	ThreadID  string
	// Names 非空时仅返回指定工具名的调用。
	Names    []string
	PageSize uint32
}

// ListPending 列出项目中处于 pending 与 claimed 状态的工具调用，自动翻页。
func (t *Tools) ListPending(ctx context.Context, p ListPendingToolsParams) iter.Seq2[ToolCallInfo, error] {
	prj := t.c.projectID(p.ProjectID)
	pageSize := p.PageSize
	if pageSize == 0 {
		pageSize = historyPageSize
	}
	return func(yield func(ToolCallInfo, error) bool) {
		token := ""
		for {
			var res *maatv1.ListPendingToolCallsResponse
			err := t.c.call(ctx, true, func(ctx context.Context) error {
				r, err := t.c.tools.ListPendingToolCalls(ctx, connect.NewRequest(&maatv1.ListPendingToolCallsRequest{
					ProjectId: prj,
					SessionId: p.SessionID,
					ThreadId:  p.ThreadID,
					Names:     p.Names,
					Page:      &maatv1.PageRequest{PageSize: pageSize, PageToken: token},
				}))
				if err != nil {
					return err
				}
				res = r.Msg
				return nil
			})
			if err != nil {
				yield(ToolCallInfo{}, err)
				return
			}
			for _, tc := range res.GetToolCalls() {
				if !yield(toolCallInfoOf(tc), nil) {
					return
				}
			}
			if token = res.GetPage().GetNextPageToken(); token == "" {
				return
			}
		}
	}
}
