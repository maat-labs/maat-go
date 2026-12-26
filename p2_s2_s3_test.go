package maat

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
)

func TestProjectEventsStreamReconnectDedupAndList(t *testing.T) {
	t0 := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	fb := &fakeBackend{
		projectConns: []func(ctx context.Context, st *connect.ServerStream[maatv1.StreamProjectEventsResponse]) error{
			// 第 1 次连接：先发心跳，再发 id=10，然后模拟可重试错误并在 trailer 带上续传 token。
			func(_ context.Context, st *connect.ServerStream[maatv1.StreamProjectEventsResponse]) error {
				if err := st.Send(&maatv1.StreamProjectEventsResponse{
					ResumeToken:  "tok-hb",
					ControlEvent: heartbeat("tok-hb", false),
				}); err != nil {
					return err
				}
				if err := st.Send(&maatv1.StreamProjectEventsResponse{
					ResumeToken: "tok-10",
					ProjectEvent: &maatv1.ProjectEvent{
						Id:        10,
						ProjectId: "prj_1",
						Event: &maatv1.Event{
							SessionId: "ses_1", Seq: 3, ThreadId: "thr_1", RunId: "run_1",
							Type: "run.completed", Time: timestamppb.New(t0),
						},
					},
				}); err != nil {
					return err
				}
				st.ResponseTrailer().Set(resumeTokenTrailer, "tok-10-trailer")
				return connect.NewError(connect.CodeUnavailable, errors.New("stream_overflow"))
			},
			// 第 2 次连接：重发重复的 id=10（应被 SDK 去重），发 id=11，然后发 closing 心跳触发立即重连。
			func(_ context.Context, st *connect.ServerStream[maatv1.StreamProjectEventsResponse]) error {
				if err := st.Send(&maatv1.StreamProjectEventsResponse{
					ResumeToken: "tok-10",
					ProjectEvent: &maatv1.ProjectEvent{
						Id: 10, ProjectId: "prj_1",
						Event: &maatv1.Event{SessionId: "ses_1", Seq: 3, Type: "run.completed"},
					},
				}); err != nil {
					return err
				}
				if err := st.Send(&maatv1.StreamProjectEventsResponse{
					ResumeToken: "tok-11",
					ProjectEvent: &maatv1.ProjectEvent{
						Id: 11, ProjectId: "prj_1",
						Event: &maatv1.Event{SessionId: "ses_2", Seq: 1, Type: "agent.tool_call"},
					},
				}); err != nil {
					return err
				}
				return st.Send(&maatv1.StreamProjectEventsResponse{
					ResumeToken:  "tok-11",
					ControlEvent: heartbeat("tok-11", true),
				})
			},
			// 第 3 次连接：发 id=12 后返回不可重试错误。
			func(_ context.Context, st *connect.ServerStream[maatv1.StreamProjectEventsResponse]) error {
				if err := st.Send(&maatv1.StreamProjectEventsResponse{
					ResumeToken: "tok-12",
					ProjectEvent: &maatv1.ProjectEvent{
						Id: 12, ProjectId: "prj_1",
						Event: &maatv1.Event{SessionId: "ses_3", Seq: 5, Type: "session.status_changed"},
					},
				}); err != nil {
					return err
				}
				return connect.NewError(connect.CodePermissionDenied, errors.New("revoked"))
			},
		},
		listProjectEvents: func(req *maatv1.ListProjectEventsRequest) (*maatv1.ListProjectEventsResponse, error) {
			if req.GetProjectId() != "prj_1" {
				t.Errorf("list project_id = %q", req.GetProjectId())
			}
			if req.GetPage().GetPageToken() == "" {
				return &maatv1.ListProjectEventsResponse{
					Events: []*maatv1.ProjectEvent{
						{Id: 1, ProjectId: "prj_1", Event: &maatv1.Event{SessionId: "ses_1", Seq: 2, Type: "run.completed"}},
					},
					Page: &maatv1.PageResponse{NextPageToken: "1"},
				}, nil
			}
			return &maatv1.ListProjectEventsResponse{
				Events: []*maatv1.ProjectEvent{
					{Id: 2, ProjectId: "prj_1", Event: &maatv1.Event{SessionId: "ses_2", Seq: 4, Type: "agent.tool_call"}},
				},
				Page: &maatv1.PageResponse{},
			}, nil
		},
	}

	c := newTestClient(t, fb).WithProject("prj_1")
	var got []ProjectEvent
	var finalErr error
	for ev, err := range c.Events.StreamProject(context.Background(), AfterID(9), WithEventTypes("run.completed", "agent.tool_call", "session.status_changed")) {
		if err != nil {
			finalErr = err
			break
		}
		got = append(got, ev)
	}
	if len(got) != 3 || got[0].ID != 10 || got[1].ID != 11 || got[2].ID != 12 {
		t.Fatalf("streamed events = %+v", got)
	}
	if got[0].SessionID != "ses_1" || got[0].Type != "run.completed" || got[0].ResumeToken != "tok-10" || !got[0].Time.Equal(t0) {
		t.Fatalf("event[0] = %+v", got[0])
	}
	var me *MaatError
	if !errors.As(finalErr, &me) || me.Code != connect.CodePermissionDenied {
		t.Fatalf("finalErr = %v, want permission_denied", finalErr)
	}
	reqs := fb.projectStreams()
	if len(reqs) != 3 {
		t.Fatalf("connections = %d, want 3", len(reqs))
	}
	if reqs[0].GetProjectId() != "prj_1" || reqs[0].GetAfterId() != 9 || len(reqs[0].GetTypes()) != 3 {
		t.Fatalf("req[0] = %+v", reqs[0])
	}
	if reqs[1].GetResumeToken() != "tok-10-trailer" || reqs[1].GetAfterId() != 10 {
		t.Fatalf("req[1] = %+v", reqs[1])
	}
	if reqs[2].GetResumeToken() != "tok-11" || reqs[2].GetAfterId() != 11 {
		t.Fatalf("req[2] = %+v", reqs[2])
	}

	// ListProject 自动翻页。
	var listed []ProjectEvent
	for ev, err := range c.Events.ListProject(context.Background(), ListProjectEventsParams{AfterID: 0, PageSize: 1}) {
		if err != nil {
			t.Fatal(err)
		}
		listed = append(listed, ev)
	}
	if len(listed) != 2 || listed[0].ID != 1 || listed[1].ID != 2 {
		t.Fatalf("listed = %+v", listed)
	}
}

func TestWebhooksCRUDAndVerifySignature(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	fb := &fakeBackend{
		createWebhook: func(req *maatv1.CreateWebhookRequest) (*maatv1.CreateWebhookResponse, error) {
			if req.GetProjectId() != "prj_1" || req.GetName() != "fairise" || req.GetUrl() != "https://hooks.example.com/maat" {
				t.Errorf("create req = %+v", req)
			}
			return &maatv1.CreateWebhookResponse{
				Webhook: &maatv1.Webhook{
					Id: "whk_1", ProjectId: "prj_1", Name: req.GetName(), Url: req.GetUrl(),
					EventTypes: req.GetEventTypes(), Enabled: true, CreatedAt: timestamppb.New(now), UpdatedAt: timestamppb.New(now),
				},
				SigningSecret: "whsec_secret_once",
			}, nil
		},
		listWebhooks: func(req *maatv1.ListWebhooksRequest) (*maatv1.ListWebhooksResponse, error) {
			if req.GetProjectId() != "prj_1" {
				t.Errorf("list project_id = %q", req.GetProjectId())
			}
			return &maatv1.ListWebhooksResponse{
				Webhooks: []*maatv1.Webhook{{Id: "whk_1", ProjectId: "prj_1", Name: "fairise", Enabled: true}},
			}, nil
		},
		updateWebhook: func(req *maatv1.UpdateWebhookRequest) (*maatv1.UpdateWebhookResponse, error) {
			if req.GetWebhookId() != "whk_1" || !req.GetReplaceEventTypes() || req.GetEnabled() {
				t.Errorf("update req = %+v", req)
			}
			return &maatv1.UpdateWebhookResponse{
				Webhook: &maatv1.Webhook{Id: "whk_1", ProjectId: "prj_1", Name: req.GetName(), Enabled: req.GetEnabled()},
			}, nil
		},
		deleteWebhook: func(req *maatv1.DeleteWebhookRequest) (*maatv1.DeleteWebhookResponse, error) {
			if req.GetProjectId() != "prj_1" || req.GetWebhookId() != "whk_1" {
				t.Errorf("delete req = %+v", req)
			}
			return &maatv1.DeleteWebhookResponse{}, nil
		},
		listWebhookDelivery: func(req *maatv1.ListWebhookDeliveriesRequest) (*maatv1.ListWebhookDeliveriesResponse, error) {
			if req.GetWebhookId() != "whk_1" || req.GetStatus() != maatv1.WebhookDeliveryStatus_WEBHOOK_DELIVERY_STATUS_DELIVERED {
				t.Errorf("list deliveries req = %+v", req)
			}
			return &maatv1.ListWebhookDeliveriesResponse{
				Deliveries: []*maatv1.WebhookDelivery{{
					Id: "whd_1", WebhookId: "whk_1", ProjectId: "prj_1", EventId: 42,
					Status: maatv1.WebhookDeliveryStatus_WEBHOOK_DELIVERY_STATUS_DELIVERED, Attempts: 2,
					LastStatusCode: 200, DeliveredAt: timestamppb.New(now), CreatedAt: timestamppb.New(now),
				}},
				Page: &maatv1.PageResponse{},
			}, nil
		},
	}

	c := newTestClient(t, fb).WithProject("prj_1")
	created, err := c.Webhooks.Create(context.Background(), CreateWebhookParams{
		Name:       "fairise",
		URL:        "https://hooks.example.com/maat",
		EventTypes: []string{"run.completed"},
	})
	if err != nil || created.SigningSecret != "whsec_secret_once" || created.Webhook.ID != "whk_1" {
		t.Fatalf("create = %+v, %v", created, err)
	}
	list, err := c.Webhooks.List(context.Background(), ListWebhooksParams{})
	if err != nil || len(list) != 1 || list[0].ID != "whk_1" {
		t.Fatalf("list = %+v, %v", list, err)
	}
	newName := "renamed"
	disabled := false
	upd, err := c.Webhooks.Update(context.Background(), UpdateWebhookParams{
		WebhookID: "whk_1", Name: &newName, Enabled: &disabled, ReplaceEventTypes: true,
	})
	if err != nil || upd.Name != "renamed" || upd.Enabled {
		t.Fatalf("update = %+v, %v", upd, err)
	}
	var deliveries []*WebhookDelivery
	for d, err := range c.Webhooks.ListDeliveries(context.Background(), ListWebhookDeliveriesParams{
		WebhookID: "whk_1", Status: WebhookDeliveryDelivered,
	}) {
		if err != nil {
			t.Fatal(err)
		}
		deliveries = append(deliveries, d)
	}
	if len(deliveries) != 1 || deliveries[0].EventID != 42 || deliveries[0].Status != WebhookDeliveryDelivered || deliveries[0].DeliveredAt == nil {
		t.Fatalf("deliveries = %+v", deliveries)
	}
	if err := c.Webhooks.Delete(context.Background(), "whk_1"); err != nil {
		t.Fatal(err)
	}

	// VerifyWebhookSignature 测试。
	sec := "whsec_demo_secret"
	ts := "1735200000"
	body := []byte(`{"id":"42","projectId":"prj_1"}`)
	mac := hmac.New(sha256.New, []byte(sec))
	mac.Write([]byte(ts + "." + string(body)))
	validSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if !VerifyWebhookSignature(sec, ts, body, validSig) {
		t.Fatal("valid webhook signature rejected")
	}
	if VerifyWebhookSignature("wrong", ts, body, validSig) {
		t.Fatal("wrong secret accepted")
	}
	if VerifyWebhookSignature(sec, "1735200001", body, validSig) {
		t.Fatal("wrong timestamp accepted")
	}
	if VerifyWebhookSignature(sec, ts, []byte(`{"id":"43"}`), validSig) {
		t.Fatal("tampered body accepted")
	}
	if VerifyWebhookSignature(sec, ts, body, hex.EncodeToString(mac.Sum(nil))) {
		t.Fatal("missing sha256= prefix accepted")
	}
}

func TestContextBlocksCreateSendAndUpdate(t *testing.T) {
	pinFalse := false
	pinTrue := true
	fb := &fakeBackend{
		create: func(req *maatv1.CreateSessionRequest) (*maatv1.CreateSessionResponse, error) {
			blocks := req.GetContextBlocks()
			if len(blocks) != 2 ||
				blocks[0].GetKey() != "rules" || blocks[0].GetPlacement() != maatv1.ContextPlacement_CONTEXT_PLACEMENT_PREFIX || blocks[0].PinAcrossCompaction != nil ||
				blocks[1].GetKey() != "tail" || blocks[1].GetPlacement() != maatv1.ContextPlacement_CONTEXT_PLACEMENT_TAIL || blocks[1].GetPinAcrossCompaction() {
				t.Errorf("create context_blocks = %+v", blocks)
			}
			return &maatv1.CreateSessionResponse{
				Session: &maatv1.Session{Id: "ses_1", ProjectId: req.GetProjectId(), PrimaryThreadId: "thr_1"},
			}, nil
		},
		send: func(req *maatv1.SendMessageRequest) (*maatv1.SendMessageResponse, error) {
			blocks := req.GetContextBlocks()
			if len(blocks) != 1 || blocks[0].GetKey() != "turn_state" || blocks[0].GetPlacement() != maatv1.ContextPlacement_CONTEXT_PLACEMENT_TAIL {
				t.Errorf("send context_blocks = %+v", blocks)
			}
			return &maatv1.SendMessageResponse{MessageId: "msg_1", RunId: "run_1", Delivery: maatv1.Delivery_DELIVERY_NEW_RUN}, nil
		},
		updateContext: func(req *maatv1.UpdateSessionContextRequest) (*maatv1.UpdateSessionContextResponse, error) {
			if req.GetProjectId() != "prj_1" || req.GetSessionId() != "ses_1" || len(req.GetUpsertBlocks()) != 1 || len(req.GetRemoveKeys()) != 1 {
				t.Errorf("update context req = %+v", req)
			}
			return &maatv1.UpdateSessionContextResponse{
				ThreadId: "thr_1",
				Blocks: []*maatv1.ContextBlock{
					{Key: "rules", Content: "v2", Placement: maatv1.ContextPlacement_CONTEXT_PLACEMENT_PREFIX, PinAcrossCompaction: &pinTrue},
				},
			}, nil
		},
	}

	c := newTestClient(t, fb).WithProject("prj_1")
	sess, err := c.Sessions.Create(context.Background(), CreateSessionParams{
		Agent: "agt_1",
		ContextBlocks: []ContextBlock{
			{Key: "rules", Content: "v1", Placement: ContextPlacementPrefix},
			{Key: "tail", Content: "now=1", Placement: ContextPlacementTail, PinAcrossCompaction: &pinFalse},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := sess.Send(context.Background(), "hello", WithContextBlocks(
		ContextBlock{Key: "turn_state", Content: "tab=main.go", Placement: ContextPlacementTail},
	)); err != nil {
		t.Fatal(err)
	}

	upd, err := sess.UpdateContext(context.Background(), UpdateContextParams{
		UpsertBlocks: []ContextBlock{
			{Key: "rules", Content: "v2", Placement: ContextPlacementPrefix, PinAcrossCompaction: &pinTrue},
		},
		RemoveKeys: []string{"old_key"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if upd.ThreadID != "thr_1" || len(upd.Blocks) != 1 || upd.Blocks[0].Key != "rules" || upd.Blocks[0].Content != "v2" ||
		upd.Blocks[0].Placement != ContextPlacementPrefix || upd.Blocks[0].PinAcrossCompaction == nil || !*upd.Blocks[0].PinAcrossCompaction {
		t.Fatalf("updated = %+v", upd)
	}
}
