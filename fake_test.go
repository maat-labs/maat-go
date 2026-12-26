package maat

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/structpb"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
	"github.com/bootun/maat-go/gen/maat/v1/maatv1connect"
)

// fakeBackend 是单元测试用的假平台：每个 RPC 的行为由测试通过函数字段指定。
type fakeBackend struct {
	maatv1connect.UnimplementedMetaServiceHandler
	maatv1connect.UnimplementedSessionServiceHandler
	maatv1connect.UnimplementedEventServiceHandler
	maatv1connect.UnimplementedToolServiceHandler
	maatv1connect.UnimplementedBlobServiceHandler
	maatv1connect.UnimplementedProjectServiceHandler
	maatv1connect.UnimplementedCredentialServiceHandler
	maatv1connect.UnimplementedModelAliasServiceHandler
	maatv1connect.UnimplementedModelServiceHandler
	maatv1connect.UnimplementedAgentServiceHandler
	maatv1connect.UnimplementedApiKeyServiceHandler
	maatv1connect.UnimplementedWebhookServiceHandler

	whoAmI      func(ctx context.Context, req *connect.Request[maatv1.WhoAmIRequest]) (*connect.Response[maatv1.WhoAmIResponse], error)
	create      func(req *maatv1.CreateSessionRequest) (*maatv1.CreateSessionResponse, error)
	get         func(req *maatv1.GetSessionRequest) (*maatv1.GetSessionResponse, error)
	list        func(req *maatv1.ListSessionsRequest) (*maatv1.ListSessionsResponse, error)
	send        func(req *maatv1.SendMessageRequest) (*maatv1.SendMessageResponse, error)
	listEvents  func(req *maatv1.ListSessionEventsRequest) (*maatv1.ListSessionEventsResponse, error)
	interrupt   func(req *maatv1.InterruptSessionRequest) (*maatv1.InterruptSessionResponse, error)
	claim       func(req *maatv1.ClaimToolCallRequest) (*maatv1.ClaimToolCallResponse, error)
	renew       func(req *maatv1.RenewToolCallLeaseRequest) (*maatv1.RenewToolCallLeaseResponse, error)
	submit      func(req *maatv1.SubmitToolResultRequest) (*maatv1.SubmitToolResultResponse, error)
	submitBatch func(req *maatv1.SubmitToolResultsRequest) (*maatv1.SubmitToolResultsResponse, error)
	pending     func(req *maatv1.ListPendingToolCallsRequest) (*maatv1.ListPendingToolCallsResponse, error)
	fork        func(req *maatv1.ForkSessionRequest) (*maatv1.ForkSessionResponse, error)
	ckpts       func(req *maatv1.ListCheckpointsRequest) (*maatv1.ListCheckpointsResponse, error)
	annotate    func(req *maatv1.AnnotateCheckpointRequest) (*maatv1.AnnotateCheckpointResponse, error)
	getBlob     func(req *maatv1.GetBlobRequest) (*maatv1.GetBlobResponse, error)
	putBlob     func(req *maatv1.PutBlobRequest) (*maatv1.PutBlobResponse, error)
	threads     func(req *maatv1.ListThreadsRequest) (*maatv1.ListThreadsResponse, error)

	createProject func(req *maatv1.CreateProjectRequest) (*maatv1.CreateProjectResponse, error)
	getProject    func(req *maatv1.GetProjectRequest) (*maatv1.GetProjectResponse, error)
	listProjects  func(req *maatv1.ListProjectsRequest) (*maatv1.ListProjectsResponse, error)
	updateProject func(req *maatv1.UpdateProjectRequest) (*maatv1.UpdateProjectResponse, error)
	deleteProject func(req *maatv1.DeleteProjectRequest) (*maatv1.DeleteProjectResponse, error)

	createCred func(req *maatv1.CreateCredentialRequest) (*maatv1.CreateCredentialResponse, error)
	getCred    func(req *maatv1.GetCredentialRequest) (*maatv1.GetCredentialResponse, error)
	listCreds  func(req *maatv1.ListCredentialsRequest) (*maatv1.ListCredentialsResponse, error)
	updateCred func(req *maatv1.UpdateCredentialRequest) (*maatv1.UpdateCredentialResponse, error)
	rotateCred func(req *maatv1.RotateCredentialKeyRequest) (*maatv1.RotateCredentialKeyResponse, error)
	deleteCred func(req *maatv1.DeleteCredentialRequest) (*maatv1.DeleteCredentialResponse, error)
	testCred   func(req *maatv1.TestCredentialRequest) (*maatv1.TestCredentialResponse, error)

	createModel  func(req *maatv1.CreateModelAliasRequest) (*maatv1.CreateModelAliasResponse, error)
	getModel     func(req *maatv1.GetModelAliasRequest) (*maatv1.GetModelAliasResponse, error)
	listModels   func(req *maatv1.ListModelAliasesRequest) (*maatv1.ListModelAliasesResponse, error)
	updateModel  func(req *maatv1.UpdateModelAliasRequest) (*maatv1.UpdateModelAliasResponse, error)
	deleteModel  func(req *maatv1.DeleteModelAliasRequest) (*maatv1.DeleteModelAliasResponse, error)
	listAvailMod func(req *maatv1.ListModelsRequest) (*maatv1.ListModelsResponse, error)

	createAgent    func(req *maatv1.CreateAgentRequest) (*maatv1.CreateAgentResponse, error)
	getAgent       func(req *maatv1.GetAgentRequest) (*maatv1.GetAgentResponse, error)
	listAgents     func(req *maatv1.ListAgentsRequest) (*maatv1.ListAgentsResponse, error)
	createAgentVer func(req *maatv1.CreateAgentVersionRequest) (*maatv1.CreateAgentVersionResponse, error)
	getAgentVer    func(req *maatv1.GetAgentVersionRequest) (*maatv1.GetAgentVersionResponse, error)
	listAgentVers  func(req *maatv1.ListAgentVersionsRequest) (*maatv1.ListAgentVersionsResponse, error)
	setCurrentVer  func(req *maatv1.SetCurrentVersionRequest) (*maatv1.SetCurrentVersionResponse, error)
	archiveAgent   func(req *maatv1.ArchiveAgentRequest) (*maatv1.ArchiveAgentResponse, error)
	unarchiveAgent func(req *maatv1.UnarchiveAgentRequest) (*maatv1.UnarchiveAgentResponse, error)

	createAPIKey func(req *maatv1.CreateApiKeyRequest) (*maatv1.CreateApiKeyResponse, error)
	listAPIKeys  func(req *maatv1.ListApiKeysRequest) (*maatv1.ListApiKeysResponse, error)
	revokeAPIKey func(req *maatv1.RevokeApiKeyRequest) (*maatv1.RevokeApiKeyResponse, error)

	updateContext       func(req *maatv1.UpdateSessionContextRequest) (*maatv1.UpdateSessionContextResponse, error)
	listProjectEvents   func(req *maatv1.ListProjectEventsRequest) (*maatv1.ListProjectEventsResponse, error)
	projectConns        []func(ctx context.Context, st *connect.ServerStream[maatv1.StreamProjectEventsResponse]) error
	projectStreamReqs   []*maatv1.StreamProjectEventsRequest
	createWebhook       func(req *maatv1.CreateWebhookRequest) (*maatv1.CreateWebhookResponse, error)
	listWebhooks        func(req *maatv1.ListWebhooksRequest) (*maatv1.ListWebhooksResponse, error)
	updateWebhook       func(req *maatv1.UpdateWebhookRequest) (*maatv1.UpdateWebhookResponse, error)
	deleteWebhook       func(req *maatv1.DeleteWebhookRequest) (*maatv1.DeleteWebhookResponse, error)
	listWebhookDelivery func(req *maatv1.ListWebhookDeliveriesRequest) (*maatv1.ListWebhookDeliveriesResponse, error)

	// conns[i] 是第 i 个事件流连接的行为；超出时连接一直保持到客户端断开。
	conns []func(ctx context.Context, st *connect.ServerStream[maatv1.StreamSessionEventsResponse]) error

	mu         sync.Mutex
	streamReqs []*maatv1.StreamSessionEventsRequest
	streamHdrs []http.Header
}

func (f *fakeBackend) WhoAmI(ctx context.Context, req *connect.Request[maatv1.WhoAmIRequest]) (*connect.Response[maatv1.WhoAmIResponse], error) {
	return f.whoAmI(ctx, req)
}

func (f *fakeBackend) CreateSession(_ context.Context, req *connect.Request[maatv1.CreateSessionRequest]) (*connect.Response[maatv1.CreateSessionResponse], error) {
	return respond(f.create(req.Msg))
}

func (f *fakeBackend) GetSession(_ context.Context, req *connect.Request[maatv1.GetSessionRequest]) (*connect.Response[maatv1.GetSessionResponse], error) {
	return respond(f.get(req.Msg))
}

func (f *fakeBackend) ListSessions(_ context.Context, req *connect.Request[maatv1.ListSessionsRequest]) (*connect.Response[maatv1.ListSessionsResponse], error) {
	return respond(f.list(req.Msg))
}

func (f *fakeBackend) SendMessage(_ context.Context, req *connect.Request[maatv1.SendMessageRequest]) (*connect.Response[maatv1.SendMessageResponse], error) {
	return respond(f.send(req.Msg))
}

func (f *fakeBackend) ListSessionEvents(_ context.Context, req *connect.Request[maatv1.ListSessionEventsRequest]) (*connect.Response[maatv1.ListSessionEventsResponse], error) {
	return respond(f.listEvents(req.Msg))
}

func (f *fakeBackend) InterruptSession(_ context.Context, req *connect.Request[maatv1.InterruptSessionRequest]) (*connect.Response[maatv1.InterruptSessionResponse], error) {
	return respond(f.interrupt(req.Msg))
}

func (f *fakeBackend) ClaimToolCall(_ context.Context, req *connect.Request[maatv1.ClaimToolCallRequest]) (*connect.Response[maatv1.ClaimToolCallResponse], error) {
	return respond(f.claim(req.Msg))
}

func (f *fakeBackend) RenewToolCallLease(_ context.Context, req *connect.Request[maatv1.RenewToolCallLeaseRequest]) (*connect.Response[maatv1.RenewToolCallLeaseResponse], error) {
	return respond(f.renew(req.Msg))
}

func (f *fakeBackend) SubmitToolResult(_ context.Context, req *connect.Request[maatv1.SubmitToolResultRequest]) (*connect.Response[maatv1.SubmitToolResultResponse], error) {
	return respond(f.submit(req.Msg))
}

func (f *fakeBackend) SubmitToolResults(_ context.Context, req *connect.Request[maatv1.SubmitToolResultsRequest]) (*connect.Response[maatv1.SubmitToolResultsResponse], error) {
	return respond(f.submitBatch(req.Msg))
}

func (f *fakeBackend) ListPendingToolCalls(_ context.Context, req *connect.Request[maatv1.ListPendingToolCallsRequest]) (*connect.Response[maatv1.ListPendingToolCallsResponse], error) {
	return respond(f.pending(req.Msg))
}

func (f *fakeBackend) ForkSession(_ context.Context, req *connect.Request[maatv1.ForkSessionRequest]) (*connect.Response[maatv1.ForkSessionResponse], error) {
	return respond(f.fork(req.Msg))
}

func (f *fakeBackend) ListCheckpoints(_ context.Context, req *connect.Request[maatv1.ListCheckpointsRequest]) (*connect.Response[maatv1.ListCheckpointsResponse], error) {
	return respond(f.ckpts(req.Msg))
}

func (f *fakeBackend) AnnotateCheckpoint(_ context.Context, req *connect.Request[maatv1.AnnotateCheckpointRequest]) (*connect.Response[maatv1.AnnotateCheckpointResponse], error) {
	return respond(f.annotate(req.Msg))
}

func (f *fakeBackend) GetBlob(_ context.Context, req *connect.Request[maatv1.GetBlobRequest]) (*connect.Response[maatv1.GetBlobResponse], error) {
	return respond(f.getBlob(req.Msg))
}

func (f *fakeBackend) PutBlob(_ context.Context, req *connect.Request[maatv1.PutBlobRequest]) (*connect.Response[maatv1.PutBlobResponse], error) {
	return respond(f.putBlob(req.Msg))
}

func (f *fakeBackend) ListThreads(_ context.Context, req *connect.Request[maatv1.ListThreadsRequest]) (*connect.Response[maatv1.ListThreadsResponse], error) {
	return respond(f.threads(req.Msg))
}

func (f *fakeBackend) CreateProject(_ context.Context, req *connect.Request[maatv1.CreateProjectRequest]) (*connect.Response[maatv1.CreateProjectResponse], error) {
	return respond(f.createProject(req.Msg))
}

func (f *fakeBackend) GetProject(_ context.Context, req *connect.Request[maatv1.GetProjectRequest]) (*connect.Response[maatv1.GetProjectResponse], error) {
	return respond(f.getProject(req.Msg))
}

func (f *fakeBackend) ListProjects(_ context.Context, req *connect.Request[maatv1.ListProjectsRequest]) (*connect.Response[maatv1.ListProjectsResponse], error) {
	return respond(f.listProjects(req.Msg))
}

func (f *fakeBackend) UpdateProject(_ context.Context, req *connect.Request[maatv1.UpdateProjectRequest]) (*connect.Response[maatv1.UpdateProjectResponse], error) {
	return respond(f.updateProject(req.Msg))
}

func (f *fakeBackend) DeleteProject(_ context.Context, req *connect.Request[maatv1.DeleteProjectRequest]) (*connect.Response[maatv1.DeleteProjectResponse], error) {
	return respond(f.deleteProject(req.Msg))
}

func (f *fakeBackend) CreateCredential(_ context.Context, req *connect.Request[maatv1.CreateCredentialRequest]) (*connect.Response[maatv1.CreateCredentialResponse], error) {
	return respond(f.createCred(req.Msg))
}

func (f *fakeBackend) GetCredential(_ context.Context, req *connect.Request[maatv1.GetCredentialRequest]) (*connect.Response[maatv1.GetCredentialResponse], error) {
	return respond(f.getCred(req.Msg))
}

func (f *fakeBackend) ListCredentials(_ context.Context, req *connect.Request[maatv1.ListCredentialsRequest]) (*connect.Response[maatv1.ListCredentialsResponse], error) {
	return respond(f.listCreds(req.Msg))
}

func (f *fakeBackend) UpdateCredential(_ context.Context, req *connect.Request[maatv1.UpdateCredentialRequest]) (*connect.Response[maatv1.UpdateCredentialResponse], error) {
	return respond(f.updateCred(req.Msg))
}

func (f *fakeBackend) RotateCredentialKey(_ context.Context, req *connect.Request[maatv1.RotateCredentialKeyRequest]) (*connect.Response[maatv1.RotateCredentialKeyResponse], error) {
	return respond(f.rotateCred(req.Msg))
}

func (f *fakeBackend) DeleteCredential(_ context.Context, req *connect.Request[maatv1.DeleteCredentialRequest]) (*connect.Response[maatv1.DeleteCredentialResponse], error) {
	return respond(f.deleteCred(req.Msg))
}

func (f *fakeBackend) TestCredential(_ context.Context, req *connect.Request[maatv1.TestCredentialRequest]) (*connect.Response[maatv1.TestCredentialResponse], error) {
	return respond(f.testCred(req.Msg))
}

func (f *fakeBackend) CreateModelAlias(_ context.Context, req *connect.Request[maatv1.CreateModelAliasRequest]) (*connect.Response[maatv1.CreateModelAliasResponse], error) {
	return respond(f.createModel(req.Msg))
}

func (f *fakeBackend) GetModelAlias(_ context.Context, req *connect.Request[maatv1.GetModelAliasRequest]) (*connect.Response[maatv1.GetModelAliasResponse], error) {
	return respond(f.getModel(req.Msg))
}

func (f *fakeBackend) ListModelAliases(_ context.Context, req *connect.Request[maatv1.ListModelAliasesRequest]) (*connect.Response[maatv1.ListModelAliasesResponse], error) {
	return respond(f.listModels(req.Msg))
}

func (f *fakeBackend) UpdateModelAlias(_ context.Context, req *connect.Request[maatv1.UpdateModelAliasRequest]) (*connect.Response[maatv1.UpdateModelAliasResponse], error) {
	return respond(f.updateModel(req.Msg))
}

func (f *fakeBackend) DeleteModelAlias(_ context.Context, req *connect.Request[maatv1.DeleteModelAliasRequest]) (*connect.Response[maatv1.DeleteModelAliasResponse], error) {
	return respond(f.deleteModel(req.Msg))
}

func (f *fakeBackend) ListModels(_ context.Context, req *connect.Request[maatv1.ListModelsRequest]) (*connect.Response[maatv1.ListModelsResponse], error) {
	return respond(f.listAvailMod(req.Msg))
}

func (f *fakeBackend) CreateAgent(_ context.Context, req *connect.Request[maatv1.CreateAgentRequest]) (*connect.Response[maatv1.CreateAgentResponse], error) {
	return respond(f.createAgent(req.Msg))
}

func (f *fakeBackend) GetAgent(_ context.Context, req *connect.Request[maatv1.GetAgentRequest]) (*connect.Response[maatv1.GetAgentResponse], error) {
	return respond(f.getAgent(req.Msg))
}

func (f *fakeBackend) ListAgents(_ context.Context, req *connect.Request[maatv1.ListAgentsRequest]) (*connect.Response[maatv1.ListAgentsResponse], error) {
	return respond(f.listAgents(req.Msg))
}

func (f *fakeBackend) CreateAgentVersion(_ context.Context, req *connect.Request[maatv1.CreateAgentVersionRequest]) (*connect.Response[maatv1.CreateAgentVersionResponse], error) {
	return respond(f.createAgentVer(req.Msg))
}

func (f *fakeBackend) GetAgentVersion(_ context.Context, req *connect.Request[maatv1.GetAgentVersionRequest]) (*connect.Response[maatv1.GetAgentVersionResponse], error) {
	return respond(f.getAgentVer(req.Msg))
}

func (f *fakeBackend) ListAgentVersions(_ context.Context, req *connect.Request[maatv1.ListAgentVersionsRequest]) (*connect.Response[maatv1.ListAgentVersionsResponse], error) {
	return respond(f.listAgentVers(req.Msg))
}

func (f *fakeBackend) SetCurrentVersion(_ context.Context, req *connect.Request[maatv1.SetCurrentVersionRequest]) (*connect.Response[maatv1.SetCurrentVersionResponse], error) {
	return respond(f.setCurrentVer(req.Msg))
}

func (f *fakeBackend) ArchiveAgent(_ context.Context, req *connect.Request[maatv1.ArchiveAgentRequest]) (*connect.Response[maatv1.ArchiveAgentResponse], error) {
	return respond(f.archiveAgent(req.Msg))
}

func (f *fakeBackend) UnarchiveAgent(_ context.Context, req *connect.Request[maatv1.UnarchiveAgentRequest]) (*connect.Response[maatv1.UnarchiveAgentResponse], error) {
	return respond(f.unarchiveAgent(req.Msg))
}

func (f *fakeBackend) CreateApiKey(_ context.Context, req *connect.Request[maatv1.CreateApiKeyRequest]) (*connect.Response[maatv1.CreateApiKeyResponse], error) {
	return respond(f.createAPIKey(req.Msg))
}

func (f *fakeBackend) ListApiKeys(_ context.Context, req *connect.Request[maatv1.ListApiKeysRequest]) (*connect.Response[maatv1.ListApiKeysResponse], error) {
	return respond(f.listAPIKeys(req.Msg))
}

func (f *fakeBackend) RevokeApiKey(_ context.Context, req *connect.Request[maatv1.RevokeApiKeyRequest]) (*connect.Response[maatv1.RevokeApiKeyResponse], error) {
	return respond(f.revokeAPIKey(req.Msg))
}

func (f *fakeBackend) UpdateSessionContext(_ context.Context, req *connect.Request[maatv1.UpdateSessionContextRequest]) (*connect.Response[maatv1.UpdateSessionContextResponse], error) {
	return respond(f.updateContext(req.Msg))
}

func (f *fakeBackend) ListProjectEvents(_ context.Context, req *connect.Request[maatv1.ListProjectEventsRequest]) (*connect.Response[maatv1.ListProjectEventsResponse], error) {
	return respond(f.listProjectEvents(req.Msg))
}

func (f *fakeBackend) StreamProjectEvents(ctx context.Context, req *connect.Request[maatv1.StreamProjectEventsRequest],
	st *connect.ServerStream[maatv1.StreamProjectEventsResponse],
) error {
	f.mu.Lock()
	i := len(f.projectStreamReqs)
	f.projectStreamReqs = append(f.projectStreamReqs, req.Msg)
	f.mu.Unlock()
	if i >= len(f.projectConns) {
		<-ctx.Done()
		return nil
	}
	return f.projectConns[i](ctx, st)
}

func (f *fakeBackend) projectStreams() []*maatv1.StreamProjectEventsRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*maatv1.StreamProjectEventsRequest(nil), f.projectStreamReqs...)
}

func (f *fakeBackend) CreateWebhook(_ context.Context, req *connect.Request[maatv1.CreateWebhookRequest]) (*connect.Response[maatv1.CreateWebhookResponse], error) {
	return respond(f.createWebhook(req.Msg))
}

func (f *fakeBackend) ListWebhooks(_ context.Context, req *connect.Request[maatv1.ListWebhooksRequest]) (*connect.Response[maatv1.ListWebhooksResponse], error) {
	return respond(f.listWebhooks(req.Msg))
}

func (f *fakeBackend) UpdateWebhook(_ context.Context, req *connect.Request[maatv1.UpdateWebhookRequest]) (*connect.Response[maatv1.UpdateWebhookResponse], error) {
	return respond(f.updateWebhook(req.Msg))
}

func (f *fakeBackend) DeleteWebhook(_ context.Context, req *connect.Request[maatv1.DeleteWebhookRequest]) (*connect.Response[maatv1.DeleteWebhookResponse], error) {
	return respond(f.deleteWebhook(req.Msg))
}

func (f *fakeBackend) ListWebhookDeliveries(_ context.Context, req *connect.Request[maatv1.ListWebhookDeliveriesRequest]) (*connect.Response[maatv1.ListWebhookDeliveriesResponse], error) {
	return respond(f.listWebhookDelivery(req.Msg))
}

func (f *fakeBackend) StreamSessionEvents(ctx context.Context, req *connect.Request[maatv1.StreamSessionEventsRequest],
	st *connect.ServerStream[maatv1.StreamSessionEventsResponse]) error {
	f.mu.Lock()
	i := len(f.streamReqs)
	f.streamReqs = append(f.streamReqs, req.Msg)
	f.streamHdrs = append(f.streamHdrs, req.Header().Clone())
	f.mu.Unlock()
	if i >= len(f.conns) {
		<-ctx.Done()
		return nil
	}
	return f.conns[i](ctx, st)
}

func (f *fakeBackend) streams() []*maatv1.StreamSessionEventsRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*maatv1.StreamSessionEventsRequest(nil), f.streamReqs...)
}

func (f *fakeBackend) header(i int) http.Header {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.streamHdrs[i]
}

func respond[T any](msg *T, err error) (*connect.Response[T], error) {
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(msg), nil
}

// newTestClient 启动假平台并返回指向它的 Client（重试与重连的退避缩短到毫秒级）。
func newTestClient(t *testing.T, f *fakeBackend) *Client {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(maatv1connect.NewMetaServiceHandler(f))
	mux.Handle(maatv1connect.NewSessionServiceHandler(f))
	mux.Handle(maatv1connect.NewEventServiceHandler(f))
	mux.Handle(maatv1connect.NewToolServiceHandler(f))
	mux.Handle(maatv1connect.NewBlobServiceHandler(f))
	mux.Handle(maatv1connect.NewProjectServiceHandler(f))
	mux.Handle(maatv1connect.NewCredentialServiceHandler(f))
	mux.Handle(maatv1connect.NewModelAliasServiceHandler(f))
	mux.Handle(maatv1connect.NewModelServiceHandler(f))
	mux.Handle(maatv1connect.NewAgentServiceHandler(f))
	mux.Handle(maatv1connect.NewApiKeyServiceHandler(f))
	mux.Handle(maatv1connect.NewWebhookServiceHandler(f))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	c := NewClient(WithBaseURL(srv.URL), WithAPIKey("test-key"), WithHTTPClient(srv.Client()),
		WithLogger(slog.New(slog.DiscardHandler)))
	c.cfg.retry = backoff{min: time.Millisecond, max: time.Millisecond}
	c.cfg.reconnect = backoff{min: time.Millisecond, max: 5 * time.Millisecond}
	return c
}

// send 在事件流上发送一条事件。
func send(st *connect.ServerStream[maatv1.StreamSessionEventsResponse], token string, ev *maatv1.Event) error {
	return st.Send(&maatv1.StreamSessionEventsResponse{Event: ev, ResumeToken: token})
}

// 以下是构造事件的辅助函数。

func marker(run, step string, attempt uint32) *maatv1.Event {
	return &maatv1.Event{Type: "stream.marker", RunId: run, StepId: step, Attempt: attempt,
		Payload: &maatv1.Event_StreamMarker{StreamMarker: &maatv1.StreamMarker{}}}
}

func delta(run, step string, attempt uint32, text string) *maatv1.Event {
	return &maatv1.Event{Type: "agent.message.delta", RunId: run, StepId: step, Attempt: attempt,
		Payload: &maatv1.Event_AgentMessageDelta{AgentMessageDelta: &maatv1.AgentMessageDelta{Text: text}}}
}

func message(seq uint64, run, step, text string) *maatv1.Event {
	return &maatv1.Event{Seq: seq, Type: "agent.message", RunId: run, StepId: step,
		Payload: &maatv1.Event_AgentMessage{AgentMessage: &maatv1.AgentMessage{Text: text}}}
}

func reset() *maatv1.Event {
	return &maatv1.Event{Type: "stream.reset", Payload: &maatv1.Event_StreamReset{StreamReset: &maatv1.StreamReset{}}}
}

func heartbeat(token string, closing bool) *maatv1.Event {
	return &maatv1.Event{Type: "stream.heartbeat",
		Payload: &maatv1.Event_StreamHeartbeat{StreamHeartbeat: &maatv1.StreamHeartbeat{ResumeToken: token, Closing: closing}}}
}

func threadStatus(seq uint64, run string, status maatv1.ThreadStatus, reason maatv1.StopReason) *maatv1.Event {
	return &maatv1.Event{Seq: seq, Type: "thread.status_changed", ThreadId: "thr_1", RunId: run,
		Payload: &maatv1.Event_ThreadStatusChanged{ThreadStatusChanged: &maatv1.ThreadStatusChanged{Status: status, StopReason: reason}}}
}

func runCompleted(seq uint64, run string) *maatv1.Event {
	return &maatv1.Event{Seq: seq, Type: "run.completed", ThreadId: "thr_1", RunId: run,
		Payload: &maatv1.Event_RunCompleted{RunCompleted: &maatv1.RunCompleted{
			StopReason: maatv1.StopReason_STOP_REASON_END_TURN, Usage: &maatv1.Usage{InputTokens: 10, OutputTokens: 5},
			FinalTextPreview: "preview",
		}}}
}

func runFailed(seq uint64, run, code, msg string) *maatv1.Event {
	return &maatv1.Event{Seq: seq, Type: "run.failed", ThreadId: "thr_1", RunId: run,
		Payload: &maatv1.Event_RunFailed{RunFailed: &maatv1.RunFailed{Code: code, Message: msg}}}
}

// 以下是工具调用相关的事件。

func toolCall(seq uint64, run, id, name string, args map[string]any, attempt uint32) *maatv1.Event {
	st, err := structpb.NewStruct(args)
	if err != nil {
		panic(err)
	}
	return &maatv1.Event{Seq: seq, Type: "agent.tool_call", ThreadId: "thr_1", RunId: run, StepId: "stp_1",
		Payload: &maatv1.Event_AgentToolCall{AgentToolCall: &maatv1.AgentToolCall{ToolCall: &maatv1.ToolCall{
			Id: id, RunId: run, ThreadId: "thr_1", StepId: "stp_1", Name: name, Kind: maatv1.ToolCallKind_TOOL_CALL_KIND_CLIENT,
			Args: st, Status: maatv1.ToolCallStatus_TOOL_CALL_STATUS_PENDING, DispatchAttempt: attempt,
		}}}}
}

func toolCompleted(seq uint64, run, id string) *maatv1.Event {
	return &maatv1.Event{Seq: seq, Type: "tool_call.completed", ThreadId: "thr_1", RunId: run, StepId: "stp_1",
		Payload: &maatv1.Event_ToolCallCompleted{ToolCallCompleted: &maatv1.ToolCallCompleted{ToolCallId: id}}}
}

func toolCancelled(seq uint64, run, id string) *maatv1.Event {
	return &maatv1.Event{Seq: seq, Type: "tool_call.cancelled", ThreadId: "thr_1", RunId: run, StepId: "stp_1",
		Payload: &maatv1.Event_ToolCallCancelled{ToolCallCancelled: &maatv1.ToolCallCancelled{ToolCallId: id, Reason: "interrupted"}}}
}

func toolReopened(seq uint64, run, id string, attempt uint32) *maatv1.Event {
	return &maatv1.Event{Seq: seq, Type: "tool_call.reopened", ThreadId: "thr_1", RunId: run, StepId: "stp_1",
		Payload: &maatv1.Event_ToolCallReopened{ToolCallReopened: &maatv1.ToolCallReopened{ToolCallId: id, DispatchAttempt: attempt}}}
}
