package maat

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
)

// TestDispatchDefer_NeverClaimsOrRenewsAndResolvesFromFreshClient 验证 P2-S4 核心闭环：
//   - 策略返回 DispatchDefer 时绝不调用 ClaimToolCall 或 RenewToolCallLease；
//   - OnDefer 收到完整的 ToolCallInfo（即便该工具未注册本地实现）；
//   - 模拟进程重启后的全新 Client 调用 c.Tools.SubmitResult（空 lease_token = 隐式认领）完成该调用并使 Run 正常结束。
func TestDispatchDefer_NeverClaimsOrRenewsAndResolvesFromFreshClient(t *testing.T) {
	var claimCalls, renewCalls atomic.Int32
	approved := make(chan struct{})
	var submitReq *maatv1.SubmitToolResultRequest
	var submitMu sync.Mutex

	f := &fakeBackend{
		create: func(*maatv1.CreateSessionRequest) (*maatv1.CreateSessionResponse, error) {
			return &maatv1.CreateSessionResponse{Session: &maatv1.Session{Id: "ses_1", ProjectId: "prj_1", PrimaryThreadId: "thr_1"}}, nil
		},
		send: func(*maatv1.SendMessageRequest) (*maatv1.SendMessageResponse, error) {
			return &maatv1.SendMessageResponse{RunId: "run_1", MessageId: "msg_1", Delivery: maatv1.Delivery_DELIVERY_NEW_RUN}, nil
		},
		claim: func(*maatv1.ClaimToolCallRequest) (*maatv1.ClaimToolCallResponse, error) {
			claimCalls.Add(1)
			return &maatv1.ClaimToolCallResponse{LeaseToken: "should_not_happen"}, nil
		},
		renew: func(*maatv1.RenewToolCallLeaseRequest) (*maatv1.RenewToolCallLeaseResponse, error) {
			renewCalls.Add(1)
			return &maatv1.RenewToolCallLeaseResponse{}, nil
		},
		submit: func(req *maatv1.SubmitToolResultRequest) (*maatv1.SubmitToolResultResponse, error) {
			submitMu.Lock()
			submitReq = req
			submitMu.Unlock()
			close(approved)
			return &maatv1.SubmitToolResultResponse{ToolCall: &maatv1.ToolCall{
				Id: req.GetToolCallId(), SessionId: "ses_1", RunId: "run_1", Name: "deploy_prod",
				Status: maatv1.ToolCallStatus_TOOL_CALL_STATUS_COMPLETED, ExecutorId: req.GetExecutorId(),
			}}, nil
		},
		conns: []func(ctx context.Context, st *connect.ServerStream[maatv1.StreamSessionEventsResponse]) error{
			func(ctx context.Context, st *connect.ServerStream[maatv1.StreamSessionEventsResponse]) error {
				if err := send(st, "t1", toolCall(1, "run_1", "tc_approve", "deploy_prod", map[string]any{"env": "prod"}, 1)); err != nil {
					return err
				}
				select {
				case <-approved:
				case <-ctx.Done():
					return ctx.Err()
				}
				if err := send(st, "t2", toolCompleted(2, "run_1", "tc_approve")); err != nil {
					return err
				}
				if err := send(st, "t3", message(3, "run_1", "stp_2", "deployed after approval")); err != nil {
					return err
				}
				return send(st, "t4", runCompleted(4, "run_1"))
			},
		},
	}

	c1 := newTestClient(t, f).WithProject("prj_1")
	s, err := c1.Sessions.Create(context.Background(), CreateSessionParams{Agent: "agt_1"})
	if err != nil {
		t.Fatal(err)
	}
	run, err := s.Send(context.Background(), "deploy to prod")
	if err != nil {
		t.Fatal(err)
	}

	deferredCh := make(chan ToolCallInfo, 1)
	doneCh := make(chan Result, 1)
	errCh := make(chan error, 1)
	go func() {
		res, werr := run.Wait(context.Background(),
			WithToolPolicy(func(_ context.Context, tc ToolCallInfo) ToolDispatchMode {
				if tc.Name == "deploy_prod" {
					return DispatchDefer
				}
				return DispatchAutoClaim
			}),
			WithOnDefer(func(_ context.Context, tc ToolCallInfo) {
				deferredCh <- tc
			}),
		)
		if werr != nil {
			errCh <- werr
			return
		}
		doneCh <- res
	}()

	var tc ToolCallInfo
	select {
	case tc = <-deferredCh:
	case werr := <-errCh:
		t.Fatalf("run.Wait error before defer: %v", werr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OnDefer")
	}
	if tc.ID != "tc_approve" || tc.Name != "deploy_prod" || tc.Args["env"] != "prod" {
		t.Fatalf("unexpected deferred ToolCallInfo: %+v", tc)
	}
	// 等待短暂窗口，确认绝无 Claim / Renew 发生。
	time.Sleep(25 * time.Millisecond)
	if claimCalls.Load() != 0 || renewCalls.Load() != 0 {
		t.Fatalf("expected 0 claims and 0 renews, got claims=%d renews=%d", claimCalls.Load(), renewCalls.Load())
	}

	// 模拟重启后的全新 Client（不同 executorID）直接隐式认领并回传审批结果。
	c2 := newTestClient(t, f).WithProject("prj_1")
	submitted, err := c2.Tools.SubmitResult(context.Background(), tc.ID, TextResult("approved by alice"),
		WithExecutorStateRef("approval_42"))
	if err != nil {
		t.Fatalf("SubmitResult: %v", err)
	}
	if submitted.Status != ToolCallCompleted || submitted.ID != "tc_approve" {
		t.Fatalf("unexpected submitted tool call: %+v", submitted)
	}

	select {
	case res := <-doneCh:
		if res.StopReason != StopEndTurn || res.Text != "deployed after approval" {
			t.Fatalf("unexpected run result: %+v", res)
		}
	case werr := <-errCh:
		t.Fatalf("run.Wait error: %v", werr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for run completion")
	}

	submitMu.Lock()
	gotReq := submitReq
	submitMu.Unlock()
	if gotReq == nil {
		t.Fatal("missing SubmitToolResultRequest")
	}
	if gotReq.GetLeaseToken() != "" {
		t.Fatalf("expected empty lease_token for implicit claim, got %q", gotReq.GetLeaseToken())
	}
	if gotReq.GetProjectId() != "prj_1" || gotReq.GetExecutorStateRef() != "approval_42" || gotReq.GetExecutorId() == "" {
		t.Fatalf("unexpected submit request fields: project=%q ref=%q exec=%q",
			gotReq.GetProjectId(), gotReq.GetExecutorStateRef(), gotReq.GetExecutorId())
	}
	if claimCalls.Load() != 0 || renewCalls.Load() != 0 {
		t.Fatalf("after completion expected 0 claims and 0 renews, got claims=%d renews=%d", claimCalls.Load(), renewCalls.Load())
	}
}

// TestErrDefer_SkipsSubmit 验证工具函数返回 ErrDefer（含包装错误）时执行器跳过 SubmitToolResult。
func TestErrDefer_SkipsSubmit(t *testing.T) {
	var submitCalls atomic.Int32
	invoked := make(chan struct{})
	f := &fakeBackend{
		create: func(*maatv1.CreateSessionRequest) (*maatv1.CreateSessionResponse, error) {
			return &maatv1.CreateSessionResponse{Session: &maatv1.Session{Id: "ses_1", PrimaryThreadId: "thr_1"}}, nil
		},
		send: func(*maatv1.SendMessageRequest) (*maatv1.SendMessageResponse, error) {
			return &maatv1.SendMessageResponse{RunId: "run_1", MessageId: "msg_1", Delivery: maatv1.Delivery_DELIVERY_NEW_RUN}, nil
		},
		claim: func(req *maatv1.ClaimToolCallRequest) (*maatv1.ClaimToolCallResponse, error) {
			return &maatv1.ClaimToolCallResponse{
				ToolCall:   &maatv1.ToolCall{Id: req.GetToolCallId(), Name: "async_job"},
				LeaseToken: "lt_1",
			}, nil
		},
		renew: func(*maatv1.RenewToolCallLeaseRequest) (*maatv1.RenewToolCallLeaseResponse, error) {
			return &maatv1.RenewToolCallLeaseResponse{}, nil
		},
		submit: func(*maatv1.SubmitToolResultRequest) (*maatv1.SubmitToolResultResponse, error) {
			submitCalls.Add(1)
			return &maatv1.SubmitToolResultResponse{}, nil
		},
		conns: []func(ctx context.Context, st *connect.ServerStream[maatv1.StreamSessionEventsResponse]) error{
			func(ctx context.Context, st *connect.ServerStream[maatv1.StreamSessionEventsResponse]) error {
				if err := send(st, "t1", toolCall(1, "run_1", "tc_async", "async_job", nil, 1)); err != nil {
					return err
				}
				select {
				case <-invoked:
				case <-ctx.Done():
					return ctx.Err()
				}
				time.Sleep(25 * time.Millisecond)
				return send(st, "t2", runCompleted(2, "run_1"))
			},
		},
	}
	asyncTool := NewTool("async_job", "defers to webhook", nil, func(context.Context, map[string]any) (string, error) {
		defer close(invoked)
		return "", fmt.Errorf("queued externally: %w", ErrDefer)
	})
	c := newTestClient(t, f)
	s, err := c.Sessions.Create(context.Background(), CreateSessionParams{Agent: "agt_1", Tools: []Tool{asyncTool}})
	if err != nil {
		t.Fatal(err)
	}
	run, err := s.Send(context.Background(), "start async job")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if submitCalls.Load() != 0 {
		t.Fatalf("expected 0 SubmitToolResult calls on ErrDefer, got %d", submitCalls.Load())
	}
}

// TestToolsFacade_CRUDAndBatch 验证 c.Tools.Claim / RenewLease / SubmitResults / ListPending。
func TestToolsFacade_CRUDAndBatch(t *testing.T) {
	exp1 := time.Now().Add(time.Minute).UTC().Truncate(time.Second)
	exp2 := exp1.Add(2 * time.Minute)
	argsSt, err := structpb.NewStruct(map[string]any{"path": "/etc/hosts"})
	if err != nil {
		t.Fatal(err)
	}
	var gotClaimReq *maatv1.ClaimToolCallRequest
	var gotRenewReq *maatv1.RenewToolCallLeaseRequest
	var gotBatchReq *maatv1.SubmitToolResultsRequest
	var listPages int

	f := &fakeBackend{
		claim: func(req *maatv1.ClaimToolCallRequest) (*maatv1.ClaimToolCallResponse, error) {
			gotClaimReq = req
			return &maatv1.ClaimToolCallResponse{
				ToolCall:       &maatv1.ToolCall{Id: req.GetToolCallId(), Name: "read_file", Status: maatv1.ToolCallStatus_TOOL_CALL_STATUS_CLAIMED},
				LeaseToken:     "lt_xyz",
				LeaseExpiresAt: timestamppb.New(exp1),
				Args:           argsSt,
			}, nil
		},
		renew: func(req *maatv1.RenewToolCallLeaseRequest) (*maatv1.RenewToolCallLeaseResponse, error) {
			gotRenewReq = req
			return &maatv1.RenewToolCallLeaseResponse{LeaseExpiresAt: timestamppb.New(exp2)}, nil
		},
		submitBatch: func(req *maatv1.SubmitToolResultsRequest) (*maatv1.SubmitToolResultsResponse, error) {
			gotBatchReq = req
			return &maatv1.SubmitToolResultsResponse{Outcomes: []*maatv1.SubmitToolResultOutcome{
				{ToolCallId: "tc_1", ToolCall: &maatv1.ToolCall{Id: "tc_1", Status: maatv1.ToolCallStatus_TOOL_CALL_STATUS_COMPLETED}},
				{
					ToolCallId:   "tc_2",
					ErrorCode:    "failed_precondition",
					ErrorMessage: "already resolved",
					ErrorInfo:    &maatv1.ErrorInfo{Reason: "tool_call_not_pending", Metadata: map[string]string{"status": "completed"}},
				},
			}}, nil
		},
		pending: func(req *maatv1.ListPendingToolCallsRequest) (*maatv1.ListPendingToolCallsResponse, error) {
			listPages++
			if req.GetProjectId() != "prj_org" {
				t.Errorf("ListPending project_id = %q, want prj_org", req.GetProjectId())
			}
			if listPages == 1 {
				return &maatv1.ListPendingToolCallsResponse{
					ToolCalls: []*maatv1.ToolCall{{Id: "tc_a", SessionId: "ses_1", Name: "deploy", Status: maatv1.ToolCallStatus_TOOL_CALL_STATUS_PENDING}},
					Page:      &maatv1.PageResponse{NextPageToken: "p2"},
				}, nil
			}
			return &maatv1.ListPendingToolCallsResponse{
				ToolCalls: []*maatv1.ToolCall{{Id: "tc_b", SessionId: "ses_2", Name: "read", Status: maatv1.ToolCallStatus_TOOL_CALL_STATUS_CLAIMED}},
			}, nil
		},
	}

	c := newTestClient(t, f).WithProject("prj_org")
	claimed, err := c.Tools.Claim(context.Background(), "tc_1", WithClaimLease(90*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if claimed.LeaseToken != "lt_xyz" || claimed.Args["path"] != "/etc/hosts" || !claimed.LeaseExpiresAt.Equal(exp1) {
		t.Fatalf("unexpected claimed: %+v", claimed)
	}
	if gotClaimReq.GetProjectId() != "prj_org" || gotClaimReq.GetLeaseSeconds() != 90 {
		t.Fatalf("unexpected claim req: project=%q lease=%d", gotClaimReq.GetProjectId(), gotClaimReq.GetLeaseSeconds())
	}

	renewedAt, err := c.Tools.RenewLease(context.Background(), "tc_1", "lt_xyz", WithRenewLease(120*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !renewedAt.Equal(exp2) || gotRenewReq.GetProjectId() != "prj_org" || gotRenewReq.GetLeaseSeconds() != 120 {
		t.Fatalf("unexpected renew: at=%v req=%+v", renewedAt, gotRenewReq)
	}

	outcomes, err := c.Tools.SubmitResults(context.Background(),
		SubmitResultItem{ToolCallID: "tc_1", LeaseToken: "lt_xyz", Result: TextResult("ok")},
		SubmitResultItem{ToolCallID: "tc_2", Result: ErrorResult("nope")},
	)
	if err != nil {
		t.Fatal(err)
	}
	if gotBatchReq.GetProjectId() != "prj_org" || len(gotBatchReq.GetResults()) != 2 {
		t.Fatalf("unexpected batch req: project=%q count=%d", gotBatchReq.GetProjectId(), len(gotBatchReq.GetResults()))
	}
	if len(outcomes) != 2 || !outcomes[0].OK() || outcomes[1].OK() || outcomes[1].ErrorReason != "tool_call_not_pending" || outcomes[1].Metadata["status"] != "completed" {
		t.Fatalf("unexpected outcomes: %+v", outcomes)
	}

	var listed []ToolCallInfo
	for tc, lerr := range c.Tools.ListPending(context.Background(), ListPendingToolsParams{}) {
		if lerr != nil {
			t.Fatal(lerr)
		}
		listed = append(listed, tc)
	}
	if len(listed) != 2 || listed[0].ID != "tc_a" || listed[1].ID != "tc_b" {
		t.Fatalf("unexpected listed pending calls: %+v", listed)
	}
}

// TestExecutor_AttachProject_MultiSessionWithPolicy 验证 AttachProject：
//   - 用单条项目流 + ListPendingToolCalls 补拉服务多个并发会话；
//   - 混合执行 DispatchAutoClaim（本地工具）、DispatchDefer（审批挂起，不认领、去重触发 OnDefer）、DispatchIgnore（忽略）；
//   - OnCursor 收到最新项目事件游标。
func TestExecutor_AttachProject_MultiSessionWithPolicy(t *testing.T) {
	var mu sync.Mutex
	claimed := map[string]int{}
	submitted := map[string]string{}
	deferred := map[string]int{}
	var lastCursorID uint64
	var lastCursorTok string
	done := make(chan struct{})

	checkDone := func() {
		mu.Lock()
		defer mu.Unlock()
		if submitted["tc_bf_auto"] == "ok:from_backfill" &&
			submitted["tc_s2_auto"] == "ok:from_stream" &&
			deferred["tc_bf_defer"] == 1 &&
			deferred["tc_s3_defer"] == 1 {
			select {
			case <-done:
			default:
				close(done)
			}
		}
	}

	argStruct := func(val string) *structpb.Struct {
		st, err := structpb.NewStruct(map[string]any{"v": val})
		if err != nil {
			panic(err)
		}
		return st
	}

	f := &fakeBackend{
		pending: func(req *maatv1.ListPendingToolCallsRequest) (*maatv1.ListPendingToolCallsResponse, error) {
			if req.GetProjectId() != "prj_multi" || req.GetSessionId() != "" {
				t.Errorf("backfill req: project=%q session=%q", req.GetProjectId(), req.GetSessionId())
			}
			// WithToolPolicy 非空时，Names 应为空，才能补拉未注册本地实现的审批工具。
			if len(req.GetNames()) != 0 {
				t.Errorf("expected empty Names filter when policy is set, got %v", req.GetNames())
			}
			return &maatv1.ListPendingToolCallsResponse{
				ToolCalls: []*maatv1.ToolCall{
					{
						Id: "tc_bf_auto", SessionId: "ses_1", RunId: "run_1", Name: "echo",
						Kind: maatv1.ToolCallKind_TOOL_CALL_KIND_CLIENT, Status: maatv1.ToolCallStatus_TOOL_CALL_STATUS_PENDING,
						Args: argStruct("from_backfill"), DispatchAttempt: 1,
					},
					{
						Id: "tc_bf_defer", SessionId: "ses_1", RunId: "run_1", Name: "approve_spend",
						Kind: maatv1.ToolCallKind_TOOL_CALL_KIND_CLIENT, Status: maatv1.ToolCallStatus_TOOL_CALL_STATUS_PENDING,
						Args: argStruct("500"), DispatchAttempt: 1,
					},
				},
			}, nil
		},
		claim: func(req *maatv1.ClaimToolCallRequest) (*maatv1.ClaimToolCallResponse, error) {
			mu.Lock()
			claimed[req.GetToolCallId()]++
			mu.Unlock()
			val := "from_stream"
			if req.GetToolCallId() == "tc_bf_auto" {
				val = "from_backfill"
			}
			return &maatv1.ClaimToolCallResponse{
				ToolCall:   &maatv1.ToolCall{Id: req.GetToolCallId(), Name: "echo"},
				LeaseToken: "lt_" + req.GetToolCallId(),
				Args:       argStruct(val),
			}, nil
		},
		renew: func(*maatv1.RenewToolCallLeaseRequest) (*maatv1.RenewToolCallLeaseResponse, error) {
			return &maatv1.RenewToolCallLeaseResponse{}, nil
		},
		submit: func(req *maatv1.SubmitToolResultRequest) (*maatv1.SubmitToolResultResponse, error) {
			mu.Lock()
			submitted[req.GetToolCallId()] = req.GetResult().GetContent()[0].GetText()
			mu.Unlock()
			checkDone()
			return &maatv1.SubmitToolResultResponse{}, nil
		},
		projectConns: []func(ctx context.Context, st *connect.ServerStream[maatv1.StreamProjectEventsResponse]) error{
			func(ctx context.Context, st *connect.ServerStream[maatv1.StreamProjectEventsResponse]) error {
				evts := []*maatv1.ProjectEvent{
					// 重叠：与 backfill 同 attempt 的 tc_bf_defer，必须去重不重复触发 OnDefer。
					{
						Id: 10, ProjectId: "prj_multi",
						Event: &maatv1.Event{
							Seq: 1, SessionId: "ses_1", RunId: "run_1", Type: "agent.tool_call",
							Payload: &maatv1.Event_AgentToolCall{AgentToolCall: &maatv1.AgentToolCall{ToolCall: &maatv1.ToolCall{
								Id: "tc_bf_defer", SessionId: "ses_1", RunId: "run_1", Name: "approve_spend",
								Kind: maatv1.ToolCallKind_TOOL_CALL_KIND_CLIENT, Status: maatv1.ToolCallStatus_TOOL_CALL_STATUS_PENDING,
								DispatchAttempt: 1,
							}}},
						},
					},
					// 会话 2 的自动执行工具。
					{
						Id: 11, ProjectId: "prj_multi",
						Event: &maatv1.Event{
							Seq: 2, SessionId: "ses_2", RunId: "run_2", Type: "agent.tool_call",
							Payload: &maatv1.Event_AgentToolCall{AgentToolCall: &maatv1.AgentToolCall{ToolCall: &maatv1.ToolCall{
								Id: "tc_s2_auto", SessionId: "ses_2", RunId: "run_2", Name: "echo",
								Kind: maatv1.ToolCallKind_TOOL_CALL_KIND_CLIENT, Status: maatv1.ToolCallStatus_TOOL_CALL_STATUS_PENDING,
								Args: argStruct("from_stream"), DispatchAttempt: 1,
							}}},
						},
					},
					// 会话 3 的审批工具与被忽略工具。
					{
						Id: 12, ProjectId: "prj_multi",
						Event: &maatv1.Event{
							Seq: 1, SessionId: "ses_3", RunId: "run_3", Type: "agent.tool_call",
							Payload: &maatv1.Event_AgentToolCall{AgentToolCall: &maatv1.AgentToolCall{ToolCall: &maatv1.ToolCall{
								Id: "tc_s3_defer", SessionId: "ses_3", RunId: "run_3", Name: "approve_spend",
								Kind: maatv1.ToolCallKind_TOOL_CALL_KIND_CLIENT, Status: maatv1.ToolCallStatus_TOOL_CALL_STATUS_PENDING,
								DispatchAttempt: 1,
							}}},
						},
					},
					{
						Id: 13, ProjectId: "prj_multi",
						Event: &maatv1.Event{
							Seq: 2, SessionId: "ses_3", RunId: "run_3", Type: "agent.tool_call",
							Payload: &maatv1.Event_AgentToolCall{AgentToolCall: &maatv1.AgentToolCall{ToolCall: &maatv1.ToolCall{
								Id: "tc_s3_ignore", SessionId: "ses_3", RunId: "run_3", Name: "other_worker",
								Kind: maatv1.ToolCallKind_TOOL_CALL_KIND_CLIENT, Status: maatv1.ToolCallStatus_TOOL_CALL_STATUS_PENDING,
								DispatchAttempt: 1,
							}}},
						},
					},
				}
				for _, pe := range evts {
					if err := st.Send(&maatv1.StreamProjectEventsResponse{
						ProjectEvent: pe,
						ResumeToken:  fmt.Sprintf("tok_%d", pe.GetId()),
					}); err != nil {
						return err
					}
				}
				<-ctx.Done()
				return nil
			},
		},
	}

	type echoArgs struct {
		V string `json:"v"`
	}
	echo := NewTool("echo", "echoes value", SchemaFor[echoArgs](), func(_ context.Context, a echoArgs) (string, error) {
		return "ok:" + a.V, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newTestClient(t, f)
	attachErr := make(chan error, 1)
	go func() {
		attachErr <- c.Executor(echo).
			WithToolPolicy(func(_ context.Context, tc ToolCallInfo) ToolDispatchMode {
				switch tc.Name {
				case "approve_spend":
					return DispatchDefer
				case "other_worker":
					return DispatchIgnore
				default:
					return DispatchAutoClaim
				}
			}).
			OnDefer(func(_ context.Context, tc ToolCallInfo) {
				mu.Lock()
				deferred[tc.ID]++
				mu.Unlock()
				checkDone()
			}).
			AttachProject(ctx, "prj_multi",
				AttachProjectAfterID(9),
				AttachProjectOnCursor(func(id uint64, tok string) {
					mu.Lock()
					lastCursorID = id
					lastCursorTok = tok
					mu.Unlock()
				}),
			)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for AttachProject tool executions and defers")
	}
	// 等待流处理完所有 4 条事件，确认 cursor 与去重结果稳定。
	time.Sleep(25 * time.Millisecond)
	cancel()
	if err := <-attachErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("AttachProject returned %v, want context.Canceled", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if claimed["tc_bf_defer"] != 0 || claimed["tc_s3_defer"] != 0 || claimed["tc_s3_ignore"] != 0 {
		t.Fatalf("deferred/ignored calls must never be claimed: %+v", claimed)
	}
	if claimed["tc_bf_auto"] != 1 || claimed["tc_s2_auto"] != 1 {
		t.Fatalf("auto calls claimed counts = %+v", claimed)
	}
	if deferred["tc_bf_defer"] != 1 || deferred["tc_s3_defer"] != 1 || deferred["tc_s3_ignore"] != 0 {
		t.Fatalf("deferred counts = %+v", deferred)
	}
	if lastCursorID != 13 || lastCursorTok != "tok_13" {
		t.Fatalf("last cursor = (%d, %q), want (13, tok_13)", lastCursorID, lastCursorTok)
	}
	reqs := f.projectStreams()
	if len(reqs) == 0 || reqs[0].GetProjectId() != "prj_multi" || reqs[0].GetAfterId() != 9 {
		t.Fatalf("unexpected StreamProjectEvents reqs: %+v", reqs)
	}
}
