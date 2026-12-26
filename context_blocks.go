package maat

import (
	"context"

	"connectrpc.com/connect"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
)

// ContextPlacement 决定动态上下文块在 Prompt 中的注入位置（P2-S3）。
type ContextPlacement string

// 动态上下文块注入位置常量。
const (
	// ContextPlacementPrefix 固定在 SystemPrompt 之后、Summary/Messages 之前，按 key 排序保持前缀缓存稳定。
	ContextPlacementPrefix ContextPlacement = "prefix"
	// ContextPlacementTail 仅作用于当前 Run 尾部，Run 结束自动清除，不污染历史与前缀缓存。
	ContextPlacementTail ContextPlacement = "tail"
)

// ContextBlock 是一个带 key 的动态上下文块（P2-S3），不以 user.message 落库。
type ContextBlock struct {
	Key       string
	Content   string
	Placement ContextPlacement
	// PinAcrossCompaction 控制压缩后是否保留；nil 时采用平台默认值（PREFIX 为 true，TAIL 为 false）。
	PinAcrossCompaction *bool
}

// WithContextBlocks 随 Send / SendInput 附带动态上下文块：
// PREFIX 块按 key 合并更新到前缀区，TAIL 块仅作用于本轮 Run。
func WithContextBlocks(blocks ...ContextBlock) SendOption {
	return func(o *sendOptions) { o.contextBlocks = append(o.contextBlocks, blocks...) }
}

// UpdateContextParams 是 Session.UpdateContext 的参数。
type UpdateContextParams struct {
	// ThreadID 为空时更新主线程。
	ThreadID     string
	UpsertBlocks []ContextBlock
	RemoveKeys   []string
}

// UpdateContextResult 是 Session.UpdateContext 的结果。
type UpdateContextResult struct {
	ThreadID string
	Blocks   []ContextBlock
}

// UpdateContext 增量新增/覆盖或删除线程的动态上下文块（不产生 user.message 事件）。
func (s *Session) UpdateContext(ctx context.Context, p UpdateContextParams) (*UpdateContextResult, error) {
	var res *maatv1.UpdateSessionContextResponse
	err := s.c.call(ctx, false, func(ctx context.Context) error {
		r, err := s.c.sessions.UpdateSessionContext(ctx, connect.NewRequest(&maatv1.UpdateSessionContextRequest{
			ProjectId:    s.projectID(),
			SessionId:    s.ID,
			ThreadId:     p.ThreadID,
			UpsertBlocks: contextBlocksToProto(p.UpsertBlocks),
			RemoveKeys:   p.RemoveKeys,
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
	return &UpdateContextResult{
		ThreadID: res.GetThreadId(),
		Blocks:   contextBlocksFromProto(res.GetBlocks()),
	}, nil
}

func contextBlocksToProto(blocks []ContextBlock) []*maatv1.ContextBlock {
	if len(blocks) == 0 {
		return nil
	}
	out := make([]*maatv1.ContextBlock, 0, len(blocks))
	for _, b := range blocks {
		pb := &maatv1.ContextBlock{
			Key:                 b.Key,
			Content:             b.Content,
			PinAcrossCompaction: b.PinAcrossCompaction,
		}
		switch b.Placement {
		case ContextPlacementPrefix:
			pb.Placement = maatv1.ContextPlacement_CONTEXT_PLACEMENT_PREFIX
		case ContextPlacementTail:
			pb.Placement = maatv1.ContextPlacement_CONTEXT_PLACEMENT_TAIL
		}
		out = append(out, pb)
	}
	return out
}

func contextBlocksFromProto(blocks []*maatv1.ContextBlock) []ContextBlock {
	if len(blocks) == 0 {
		return nil
	}
	out := make([]ContextBlock, 0, len(blocks))
	for _, pb := range blocks {
		var pin *bool
		if pb.PinAcrossCompaction != nil {
			v := pb.GetPinAcrossCompaction()
			pin = &v
		}
		out = append(out, ContextBlock{
			Key:                 pb.GetKey(),
			Content:             pb.GetContent(),
			Placement:           enumOf[ContextPlacement](pb.GetPlacement(), "CONTEXT_PLACEMENT_"),
			PinAcrossCompaction: pin,
		})
	}
	return out
}
