package maat

import (
	"bytes"
	"context"
	"strings"
	"testing"

	maatv1 "github.com/bootun/maat-go/gen/maat/v1"
)

func TestP2S5_ModelProtocolBlobsPutAndMultimodalParts(t *testing.T) {
	png := []byte{0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a}
	ref := "sha256:" + strings.Repeat("a", 64)

	var gotCreate *maatv1.CreateModelAliasRequest
	var gotUpdate *maatv1.UpdateModelAliasRequest
	var gotPutBlob *maatv1.PutBlobRequest
	var gotSend *maatv1.SendMessageRequest

	f := &fakeBackend{
		createModel: func(req *maatv1.CreateModelAliasRequest) (*maatv1.CreateModelAliasResponse, error) {
			gotCreate = req
			return &maatv1.CreateModelAliasResponse{ModelAlias: &maatv1.ModelAlias{
				Id: "mdl_1", ProjectId: req.GetProjectId(), Alias: req.GetModelAlias().GetAlias(),
				UpstreamModel: req.GetModelAlias().GetUpstreamModel(), Protocol: req.GetModelAlias().GetProtocol(),
			}}, nil
		},
		updateModel: func(req *maatv1.UpdateModelAliasRequest) (*maatv1.UpdateModelAliasResponse, error) {
			gotUpdate = req
			return &maatv1.UpdateModelAliasResponse{ModelAlias: &maatv1.ModelAlias{
				Id: req.GetModelAlias().GetId(), ProjectId: req.GetProjectId(), Alias: "claude",
				Protocol: req.GetModelAlias().GetProtocol(),
			}}, nil
		},
		listAvailMod: func(req *maatv1.ListModelsRequest) (*maatv1.ListModelsResponse, error) {
			return &maatv1.ListModelsResponse{Models: []*maatv1.Model{{
				Alias: "claude", DisplayName: "Claude Sonnet", Protocol: maatv1.ModelProtocol_MODEL_PROTOCOL_ANTHROPIC_MESSAGES,
			}}}, nil
		},
		putBlob: func(req *maatv1.PutBlobRequest) (*maatv1.PutBlobResponse, error) {
			gotPutBlob = req
			return &maatv1.PutBlobResponse{Ref: ref, MediaType: "image/png", Size: uint64(len(req.GetData()))}, nil
		},
		create: func(*maatv1.CreateSessionRequest) (*maatv1.CreateSessionResponse, error) {
			return &maatv1.CreateSessionResponse{Session: &maatv1.Session{Id: "ses_1", ProjectId: "prj_1", PrimaryThreadId: "thr_1"}}, nil
		},
		send: func(req *maatv1.SendMessageRequest) (*maatv1.SendMessageResponse, error) {
			gotSend = req
			return &maatv1.SendMessageResponse{RunId: "run_1", MessageId: "msg_1", Delivery: maatv1.Delivery_DELIVERY_NEW_RUN}, nil
		},
	}

	c := newTestClient(t, f).WithProject("prj_1")

	// 1. Create / Update / ListAvailable ModelProtocol.
	alias, err := c.Models.Create(context.Background(), CreateModelAliasParams{
		Alias:           "claude",
		CredentialID:    "crd_1",
		UpstreamModel:   "claude-sonnet-4-5",
		Protocol:        ProtocolAnthropicMessages,
		ContextWindow:   200000,
		MaxOutputTokens: 8192,
	})
	if err != nil {
		t.Fatal(err)
	}
	if alias.Protocol != ProtocolAnthropicMessages ||
		gotCreate.GetModelAlias().GetProtocol() != maatv1.ModelProtocol_MODEL_PROTOCOL_ANTHROPIC_MESSAGES {
		t.Fatalf("unexpected create alias protocol: %+v / %v", alias, gotCreate.GetModelAlias().GetProtocol())
	}

	nextProto := ProtocolOpenAIChat
	updated, err := c.Models.Update(context.Background(), UpdateModelAliasParams{
		ID:       "mdl_1",
		Protocol: &nextProto,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Protocol != ProtocolOpenAIChat || len(gotUpdate.GetUpdateMask().GetPaths()) != 1 || gotUpdate.GetUpdateMask().GetPaths()[0] != "protocol" {
		t.Fatalf("unexpected update: %+v mask=%v", updated, gotUpdate.GetUpdateMask().GetPaths())
	}

	var avail []*Model
	for m, err := range c.Models.ListAvailable(context.Background(), ListModelsParams{}) {
		if err != nil {
			t.Fatal(err)
		}
		avail = append(avail, m)
	}
	if len(avail) != 1 || avail[0].Protocol != ProtocolAnthropicMessages {
		t.Fatalf("unexpected available models: %+v", avail)
	}

	// 2. Blobs.Put + ImagePart / BlobPart on SendInput.
	uploaded, err := c.Blobs.Put(context.Background(), PutBlobParams{
		MediaType: "image/png",
		Filename:  "ui.png",
		Data:      png,
	})
	if err != nil {
		t.Fatal(err)
	}
	if uploaded.Ref != ref || uploaded.MediaType != "image/png" || uploaded.Size != uint64(len(png)) {
		t.Fatalf("unexpected uploaded blob: %+v", uploaded)
	}
	if gotPutBlob.GetProjectId() != "prj_1" || !bytes.Equal(gotPutBlob.GetData(), png) || gotPutBlob.GetFilename() != "ui.png" {
		t.Fatalf("unexpected PutBlobRequest: project=%q filename=%q len=%d",
			gotPutBlob.GetProjectId(), gotPutBlob.GetFilename(), len(gotPutBlob.GetData()))
	}

	s, err := c.Sessions.Create(context.Background(), CreateSessionParams{Agent: "agt_1"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.SendInput(context.Background(), MessageInput{
		Parts: []ContentPart{
			{Text: "Inspect these attachments"},
			ImagePart(uploaded.Ref, "image/png"),
			BlobPart(uploaded.Ref, "application/pdf", "spec.pdf"),
		},
	}); err != nil {
		t.Fatal(err)
	}
	parts := gotSend.GetMessage().GetParts()
	if len(parts) != 3 ||
		parts[0].GetText() != "Inspect these attachments" ||
		parts[1].GetBlob().GetBlobRef() != ref || parts[1].GetBlob().GetMediaType() != "image/png" ||
		parts[2].GetBlob().GetFilename() != "spec.pdf" || parts[2].GetBlob().GetMediaType() != "application/pdf" {
		t.Fatalf("unexpected multimodal message parts: %+v", parts)
	}
}
