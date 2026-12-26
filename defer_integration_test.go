//go:build integration

package maat_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bootun/maat-go"
	"github.com/bootun/maat-go/internal/testenv"
)

// TestIntegration_DeferredApprovalAndImplicitSubmit 验证真实 maat 栈上的 P2-S4 人工审批闭环：
//   - 执行器通过 WithToolPolicy 返回 DispatchDefer 挂起审批工具，不认领不续约；
//   - 全新 Client（模拟进程重启后的审批回调）直接调用 c.Tools.SubmitResult（无 lease_token 隐式认领）完成审批；
//   - 会话恢复并产出最终文本。
func TestIntegration_DeferredApprovalAndImplicitSubmit(t *testing.T) {
	e := testenv.Load(t)
	agent := e.NewAgent(t, "script", testenv.Script(
		`{"tool_calls":[{"name":"approve_action","args":{"target":"prod"}}]}`,
		`{"text":"approval result: {{tool_results}}"}`,
	))
	approveTool := maat.NewTool("approve_action", "requires human approval", nil,
		func(context.Context, map[string]any) (string, error) {
			return "", errors.New("must not be auto-executed")
		})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	s, err := newClient(e).Sessions.Create(ctx, maat.CreateSessionParams{
		Agent: agent,
		Tools: []maat.Tool{approveTool},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := s.Send(ctx, "please run prod action")
	if err != nil {
		t.Fatal(err)
	}

	deferred := make(chan maat.ToolCallInfo, 1)
	go func() {
		select {
		case tc := <-deferred:
			// 模拟重启后的全新 Client 以隐式认领回传审批结果。
			if _, serr := newClient(e).Tools.SubmitResult(ctx, tc.ID, maat.TextResult("approved")); serr != nil {
				t.Errorf("implicit SubmitResult failed: %v", serr)
			}
		case <-ctx.Done():
		}
	}()

	res, err := run.Wait(ctx,
		maat.WithToolPolicy(func(_ context.Context, tc maat.ToolCallInfo) maat.ToolDispatchMode {
			if tc.Name == "approve_action" {
				return maat.DispatchDefer
			}
			return maat.DispatchAutoClaim
		}),
		maat.WithOnDefer(func(_ context.Context, tc maat.ToolCallInfo) {
			deferred <- tc
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if res.StopReason != maat.StopEndTurn || res.Text != "approval result: approved" {
		t.Fatalf("unexpected result: %+v", res)
	}
}
