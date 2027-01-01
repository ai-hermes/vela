package ateapi

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	ateapipb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestMapErrorClassification(t *testing.T) {
	cases := []struct {
		code codes.Code
		want error
	}{
		{codes.AlreadyExists, ErrAlreadyExists},
		{codes.PermissionDenied, ErrPermissionDenied},
		{codes.Unauthenticated, ErrPermissionDenied},
		{codes.ResourceExhausted, ErrCapacity},
		{codes.Unavailable, ErrUnavailable},
		{codes.DeadlineExceeded, ErrUnavailable},
		{codes.Aborted, ErrUnavailable},
		{codes.NotFound, ErrNotFound},
		{codes.InvalidArgument, ErrInvalidArgument},
		{codes.Internal, ErrUnknown},
	}
	for _, test := range cases {
		err := mapError(status.Error(test.code, "original detail"))
		if !errors.Is(err, test.want) || !strings.Contains(err.Error(), "original detail") {
			t.Fatalf("mapError(%s) = %v, want %v with detail", test.code, err, test.want)
		}
	}
	if err := mapError(context.DeadlineExceeded); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("context deadline = %v", err)
	}
	if err := mapError(nil); err != nil {
		t.Fatalf("mapError(nil) = %v", err)
	}
}

type fakeControl struct {
	ateapipb.UnimplementedControlServer
	mu sync.Mutex

	createActorErr  error
	getActor        *ateapipb.Actor
	getActorErr     error
	createdRequests []*ateapipb.CreateActorRequest
	getRequests     []*ateapipb.GetActorRequest

	egressErr      error
	egressRequests []*ateapipb.CreateActorEgressPolicyRequest

	resumeActor *ateapipb.Actor
	resumeErr   error
	resumed     bool

	deleteErr error

	suspendActor     *ateapipb.Actor
	suspendErr       error
	suspendRequests  []*ateapipb.SuspendActorRequest
	egressPolicy     *ateapipb.EgressPolicy
	getEgressErr     error
	getEgressReqs    []*ateapipb.GetActorEgressPolicyRequest
	updateEgressErr  error
	updateEgressReqs []*ateapipb.UpdateActorEgressPolicyRequest
}

func (f *fakeControl) CreateActor(_ context.Context, req *ateapipb.CreateActorRequest) (*ateapipb.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createdRequests = append(f.createdRequests, req)
	if f.createActorErr != nil {
		return nil, f.createActorErr
	}
	return &ateapipb.Actor{
		Metadata: &ateapipb.ResourceMetadata{
			Atespace: req.GetActor().GetMetadata().GetAtespace(),
			Name:     req.GetActor().GetMetadata().GetName(),
			Uid:      "uid-created",
		},
		Status: &ateapipb.ActorStatus{State: ateapipb.ActorState_ACTOR_STATE_SUSPENDED},
	}, nil
}

func (f *fakeControl) GetActor(_ context.Context, req *ateapipb.GetActorRequest) (*ateapipb.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getRequests = append(f.getRequests, req)
	if f.getActorErr != nil {
		return nil, f.getActorErr
	}
	return f.getActor, nil
}

func (f *fakeControl) CreateActorEgressPolicy(_ context.Context, req *ateapipb.CreateActorEgressPolicyRequest) (*ateapipb.EgressPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.egressRequests = append(f.egressRequests, req)
	if f.egressErr != nil {
		return nil, f.egressErr
	}
	return req.GetEgressPolicy(), nil
}

func (f *fakeControl) ResumeActor(_ context.Context, req *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.resumeErr != nil {
		return nil, f.resumeErr
	}
	actor := f.resumeActor
	if actor == nil {
		actor = &ateapipb.Actor{
			Metadata: &ateapipb.ResourceMetadata{
				Atespace: req.GetActor().GetAtespace(),
				Name:     req.GetActor().GetName(),
				Uid:      "uid-created",
			},
			Status: &ateapipb.ActorStatus{State: ateapipb.ActorState_ACTOR_STATE_RUNNING},
		}
	}
	return &ateapipb.ResumeActorResponse{Actor: actor, Resumed: f.resumed}, nil
}

func (f *fakeControl) SuspendActor(_ context.Context, req *ateapipb.SuspendActorRequest) (*ateapipb.SuspendActorResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.suspendRequests = append(f.suspendRequests, req)
	if f.suspendErr != nil {
		return nil, f.suspendErr
	}
	actor := f.suspendActor
	if actor == nil {
		actor = &ateapipb.Actor{
			Metadata: &ateapipb.ResourceMetadata{
				Atespace: req.GetActor().GetAtespace(), Name: req.GetActor().GetName(), Uid: "uid-1",
			},
			Status: &ateapipb.ActorStatus{State: ateapipb.ActorState_ACTOR_STATE_SUSPENDED},
		}
	}
	return &ateapipb.SuspendActorResponse{Actor: actor}, nil
}

func (f *fakeControl) GetActorEgressPolicy(_ context.Context, req *ateapipb.GetActorEgressPolicyRequest) (*ateapipb.EgressPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getEgressReqs = append(f.getEgressReqs, req)
	if f.getEgressErr != nil {
		return nil, f.getEgressErr
	}
	return f.egressPolicy, nil
}

func (f *fakeControl) UpdateActorEgressPolicy(_ context.Context, req *ateapipb.UpdateActorEgressPolicyRequest) (*ateapipb.EgressPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updateEgressReqs = append(f.updateEgressReqs, req)
	if f.updateEgressErr != nil {
		return nil, f.updateEgressErr
	}
	return req.GetEgressPolicy(), nil
}

func (f *fakeControl) DeleteActor(_ context.Context, req *ateapipb.DeleteActorRequest) (*ateapipb.Actor, error) {
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	return &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{
		Atespace: req.GetActor().GetAtespace(), Name: req.GetActor().GetName(), Uid: "uid-created",
	}}, nil
}

func startFake(t *testing.T, control ateapipb.ControlServer) *Client {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	ateapipb.RegisterControlServer(server, control)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.DialContext(context.Background(), "bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return newClient(conn, "bufnet")
}

func TestCreateActorAlreadyExistsFallsBackToGetActor(t *testing.T) {
	fake := &fakeControl{
		createActorErr: status.Error(codes.AlreadyExists, "exists"),
		getActor: &ateapipb.Actor{
			Metadata:      &ateapipb.ResourceMetadata{Atespace: "space", Name: "agg-name", Uid: "uid-existing"},
			ActorTemplate: &ateapipb.ObjectRef{Atespace: "space", Name: "existing-template"},
			Status:        &ateapipb.ActorStatus{State: ateapipb.ActorState_ACTOR_STATE_SUSPENDED},
		},
	}
	client := startFake(t, fake)
	actor, err := client.CreateActor(context.Background(), "space", "agg-name", "runtime-template")
	if err != nil {
		t.Fatal(err)
	}
	if actor.UID != "uid-existing" || actor.State != "ACTOR_STATE_SUSPENDED" {
		t.Fatalf("unexpected actor: %+v", actor)
	}
	if actor.TemplateAtespace != "space" || actor.TemplateName != "existing-template" {
		t.Fatalf("unexpected existing Actor template: %+v", actor)
	}
	if len(fake.createdRequests) != 1 {
		t.Fatalf("create requests = %d", len(fake.createdRequests))
	}
	created := fake.createdRequests[0].GetActor()
	if created.GetMetadata().GetAtespace() != "space" || created.GetMetadata().GetName() != "agg-name" ||
		created.GetActorTemplate().GetAtespace() != "space" || created.GetActorTemplate().GetName() != "runtime-template" {
		t.Fatalf("unexpected create request: %+v", created)
	}
	if len(fake.getRequests) != 1 || fake.getRequests[0].GetActor().GetName() != "agg-name" {
		t.Fatalf("get requests = %+v", fake.getRequests)
	}
}

func TestCreateActorValidatesReturnedIdentity(t *testing.T) {
	fake := &fakeControl{
		getActor: &ateapipb.Actor{
			Metadata: &ateapipb.ResourceMetadata{Atespace: "space", Name: "wrong", Uid: "uid-existing"},
		},
	}
	fake.createActorErr = status.Error(codes.AlreadyExists, "exists")
	client := startFake(t, fake)
	if _, err := client.CreateActor(context.Background(), "space", "agg-name", "template"); err == nil {
		t.Fatal("wrong actor identity accepted")
	}
	fake.getActor = &ateapipb.Actor{Metadata: &ateapipb.ResourceMetadata{Atespace: "space", Name: "agg-name"}}
	if _, err := client.CreateActor(context.Background(), "space", "agg-name", "template"); err == nil {
		t.Fatal("empty uid accepted")
	}
}

func TestCreateActorEgressPolicyIdempotentAndConvertsRules(t *testing.T) {
	fake := &fakeControl{egressErr: status.Error(codes.AlreadyExists, "exists")}
	client := startFake(t, fake)
	rules := []actor.EgressRule{{
		TlsPassthrough: &actor.TlsPassthroughRule{
			Hostnames: []string{"pg.example.svc", "llm.example.com"},
			Ports:     actor.EgressPorts{Numbers: []int32{5432, 443}},
		},
	}}
	if err := client.CreateActorEgressPolicy(context.Background(), "space", "agg-name", rules); err != nil {
		t.Fatalf("AlreadyExists must be idempotent: %v", err)
	}
	if len(fake.egressRequests) != 1 {
		t.Fatalf("egress requests = %d", len(fake.egressRequests))
	}
	req := fake.egressRequests[0]
	if req.GetActor().GetAtespace() != "space" || req.GetActor().GetName() != "agg-name" ||
		req.GetEgressPolicy().GetMetadata().GetAtespace() != "space" ||
		req.GetEgressPolicy().GetMetadata().GetName() != "default" {
		t.Fatalf("unexpected egress request metadata: %+v", req)
	}
	gotRule := req.GetEgressPolicy().GetRules()[0].GetTlsPassthrough()
	if len(gotRule.GetHostnames()) != 2 || len(gotRule.GetPorts().GetNumbers()) != 2 ||
		gotRule.GetPorts().GetNumbers()[0] != 5432 {
		t.Fatalf("unexpected egress rule: %+v", gotRule)
	}
	if err := client.CreateActorEgressPolicy(context.Background(), "space", "agg-name", nil); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("empty rules error = %v", err)
	}
	if len(fake.egressRequests) != 1 {
		t.Fatal("invalid rules reached server")
	}
}

func TestResumeActorRequiresRunningState(t *testing.T) {
	fake := &fakeControl{
		resumed: true,
		resumeActor: &ateapipb.Actor{
			Metadata: &ateapipb.ResourceMetadata{Atespace: "space", Name: "agg-name", Uid: "uid-1"},
			Status:   &ateapipb.ActorStatus{State: ateapipb.ActorState_ACTOR_STATE_SUSPENDED},
		},
	}
	client := startFake(t, fake)
	_, _, err := client.ResumeActor(context.Background(), "space", "agg-name")
	if err == nil || !strings.Contains(err.Error(), "ACTOR_STATE_SUSPENDED") {
		t.Fatalf("non-running state error = %v", err)
	}
	fake.resumeActor.Status.State = ateapipb.ActorState_ACTOR_STATE_RUNNING
	actor, resumed, err := client.ResumeActor(context.Background(), "space", "agg-name")
	if err != nil || !resumed || actor.UID != "uid-1" || actor.State != "ACTOR_STATE_RUNNING" {
		t.Fatalf("resume actor=%+v resumed=%v err=%v", actor, resumed, err)
	}
}

func TestDeleteActorErrorMapping(t *testing.T) {
	fake := &fakeControl{deleteErr: status.Error(codes.NotFound, "missing")}
	client := startFake(t, fake)
	if err := client.DeleteActor(context.Background(), "space", "agg-name"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delete error = %v", err)
	}
}

func TestSuspendActorValidatesStateAndMapsErrors(t *testing.T) {
	fake := &fakeControl{}
	client := startFake(t, fake)
	suspended, err := client.SuspendActor(context.Background(), "space", "agg-name")
	if err != nil {
		t.Fatal(err)
	}
	if suspended.State != "ACTOR_STATE_SUSPENDED" || suspended.UID != "uid-1" {
		t.Fatalf("suspended actor = %+v", suspended)
	}
	if len(fake.suspendRequests) != 1 ||
		fake.suspendRequests[0].GetActor().GetAtespace() != "space" ||
		fake.suspendRequests[0].GetActor().GetName() != "agg-name" {
		t.Fatalf("suspend requests = %+v", fake.suspendRequests)
	}
	fake.suspendActor = &ateapipb.Actor{
		Metadata: &ateapipb.ResourceMetadata{Atespace: "space", Name: "agg-name", Uid: "uid-1"},
		Status:   &ateapipb.ActorStatus{State: ateapipb.ActorState_ACTOR_STATE_RUNNING},
	}
	if _, err := client.SuspendActor(context.Background(), "space", "agg-name"); err == nil || !strings.Contains(err.Error(), "ACTOR_STATE_RUNNING") {
		t.Fatalf("running state error = %v", err)
	}
	fake.suspendErr = status.Error(codes.NotFound, "missing")
	if _, err := client.SuspendActor(context.Background(), "space", "agg-name"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("not found error = %v", err)
	}
	if _, err := client.SuspendActor(context.Background(), "", "agg-name"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("invalid argument error = %v", err)
	}
}

func validEgressPolicy() *ateapipb.EgressPolicy {
	return &ateapipb.EgressPolicy{
		Metadata: &ateapipb.ResourceMetadata{Atespace: "space", Name: "default", Uid: "policy-uid", Version: 7},
		Rules: []*ateapipb.EgressRule{{
			TlsPassthrough: &ateapipb.TlsPassthroughRule{
				Hostnames: []string{"pg.example.svc"},
				Ports:     &ateapipb.Ports{Numbers: []int32{5432}},
			},
		}},
	}
}

func TestGetActorEgressPolicyValidatesMetadata(t *testing.T) {
	fake := &fakeControl{egressPolicy: validEgressPolicy()}
	client := startFake(t, fake)
	policy, err := client.GetActorEgressPolicy(context.Background(), "space", "agg-name")
	if err != nil {
		t.Fatal(err)
	}
	if policy.UID != "policy-uid" || policy.Version != 7 || policy.Name != "default" || len(policy.Rules) != 1 {
		t.Fatalf("policy = %+v", policy)
	}
	if len(fake.getEgressReqs) != 1 || fake.getEgressReqs[0].GetActor().GetName() != "agg-name" ||
		fake.getEgressReqs[0].GetName() != "default" {
		t.Fatalf("get egress requests = %+v", fake.getEgressReqs)
	}
	fake.egressPolicy = validEgressPolicy()
	fake.egressPolicy.Metadata.Version = 0
	if _, err := client.GetActorEgressPolicy(context.Background(), "space", "agg-name"); err == nil {
		t.Fatal("policy without version accepted")
	}
	fake.egressPolicy = validEgressPolicy()
	fake.egressPolicy.Metadata.Name = "other"
	if _, err := client.GetActorEgressPolicy(context.Background(), "space", "agg-name"); err == nil {
		t.Fatal("non-default policy accepted")
	}
	fake.egressPolicy = nil
	if _, err := client.GetActorEgressPolicy(context.Background(), "space", "agg-name"); err == nil {
		t.Fatal("nil policy accepted")
	}
}

func TestUpdateActorEgressPolicyUsesMetadataPrecondition(t *testing.T) {
	fake := &fakeControl{egressPolicy: validEgressPolicy()}
	client := startFake(t, fake)
	rules := []actor.EgressRule{{
		TlsPassthrough: &actor.TlsPassthroughRule{
			Hostnames: []string{"llm.example.com"},
			Ports:     actor.EgressPorts{Numbers: []int32{443}},
		},
	}}
	if err := client.UpdateActorEgressPolicy(context.Background(), "space", "agg-name", rules); err != nil {
		t.Fatal(err)
	}
	if len(fake.getEgressReqs) != 1 || len(fake.updateEgressReqs) != 1 {
		t.Fatalf("get=%d update=%d", len(fake.getEgressReqs), len(fake.updateEgressReqs))
	}
	req := fake.updateEgressReqs[0]
	metadata := req.GetEgressPolicy().GetMetadata()
	if req.GetActor().GetAtespace() != "space" || req.GetActor().GetName() != "agg-name" ||
		metadata.GetAtespace() != "space" || metadata.GetName() != "default" ||
		metadata.GetUid() != "policy-uid" || metadata.GetVersion() != 7 {
		t.Fatalf("update request metadata = %+v", req)
	}
	gotRule := req.GetEgressPolicy().GetRules()[0].GetTlsPassthrough()
	if len(gotRule.GetHostnames()) != 1 || gotRule.GetHostnames()[0] != "llm.example.com" ||
		gotRule.GetPorts().GetNumbers()[0] != 443 {
		t.Fatalf("update rules = %+v", gotRule)
	}
	fake.updateEgressErr = status.Error(codes.Aborted, "version conflict")
	if err := client.UpdateActorEgressPolicy(context.Background(), "space", "agg-name", rules); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("aborted conflict error = %v", err)
	}
	fake.getEgressErr = status.Error(codes.NotFound, "missing")
	if err := client.UpdateActorEgressPolicy(context.Background(), "space", "agg-name", rules); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing policy error = %v", err)
	}
	if err := client.UpdateActorEgressPolicy(context.Background(), "space", "agg-name", nil); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("empty rules error = %v", err)
	}
}

func TestCreateActorEgressPolicyConvertsHttpsRules(t *testing.T) {
	fake := &fakeControl{}
	client := startFake(t, fake)
	rules := []actor.EgressRule{
		{
			Https: &actor.HttpsRule{
				Hostnames: []string{"memory.example.com"},
				Effects: actor.HttpsEffects{ReplaceHeaders: []actor.CredentialHeader{{
					Header:   "Authorization",
					Prefix:   "Bearer ",
					ActorJwt: &actor.ActorJwtSource{Audiences: []string{"vela-memory"}, ExpirationSeconds: 600},
				}}},
			},
		},
		{
			Https: &actor.HttpsRule{
				Hostnames: []string{"api.example.com"},
				Ports:     &actor.EgressPorts{Numbers: []int32{443}},
				Effects: actor.HttpsEffects{ReplaceHeaders: []actor.CredentialHeader{{
					Header: "Authorization",
					Prefix: "Bearer ",
					TokenExchange: &actor.TokenExchangeSource{
						TokenUrl:           "https://obo.example.com/token",
						SubjectActorJwt:    &actor.ActorJwtSource{Audiences: []string{"vela-obo"}, ExpirationSeconds: 600},
						Audiences:          []string{"provider:docs"},
						RequestedTokenType: "urn:ietf:params:oauth:token-type:access_token",
					},
				}}},
			},
		},
	}
	if err := client.CreateActorEgressPolicy(context.Background(), "space", "agg-name", rules); err != nil {
		t.Fatal(err)
	}
	if len(fake.egressRequests) != 1 || len(fake.egressRequests[0].GetEgressPolicy().GetRules()) != 2 {
		t.Fatalf("egress requests = %+v", fake.egressRequests)
	}
	first := fake.egressRequests[0].GetEgressPolicy().GetRules()[0].GetHttps()
	if first == nil || first.GetPorts() != nil || len(first.GetHostnames()) != 1 {
		t.Fatalf("first https rule = %+v", first)
	}
	headers := first.GetEffects().GetReplaceHeaders()
	if len(headers) != 1 || headers[0].GetHeader() != "Authorization" || headers[0].GetPrefix() != "Bearer " ||
		headers[0].GetCredentialUri() != "" || headers[0].GetActorJwt() == nil ||
		len(headers[0].GetActorJwt().GetAudiences()) != 1 || headers[0].GetActorJwt().GetExpirationSeconds() != 600 {
		t.Fatalf("first replaceHeaders = %+v", headers)
	}
	second := fake.egressRequests[0].GetEgressPolicy().GetRules()[1].GetHttps()
	if second == nil || second.GetPorts().GetNumbers()[0] != 443 {
		t.Fatalf("second https rule = %+v", second)
	}
	exchange := second.GetEffects().GetReplaceHeaders()[0].GetTokenExchange()
	if exchange == nil || exchange.GetTokenUrl() != "https://obo.example.com/token" ||
		exchange.GetSubjectActorJwt().GetAudiences()[0] != "vela-obo" ||
		len(exchange.GetAudiences()) != 1 || exchange.GetAudiences()[0] != "provider:docs" {
		t.Fatalf("token exchange = %+v", exchange)
	}
	// An invalid https rule is rejected before it reaches the server.
	bad := []actor.EgressRule{{
		Https: &actor.HttpsRule{
			Hostnames: []string{"*.example.com"},
			Effects: actor.HttpsEffects{ReplaceHeaders: []actor.CredentialHeader{{
				Header:   "Authorization",
				ActorJwt: &actor.ActorJwtSource{Audiences: []string{"x"}, ExpirationSeconds: 600},
			}}},
		},
	}}
	if err := client.CreateActorEgressPolicy(context.Background(), "space", "agg-name", bad); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("wildcard https rule error = %v", err)
	}
	if len(fake.egressRequests) != 1 {
		t.Fatal("invalid https rules reached server")
	}
}

func TestGetActorEgressPolicyConvertsHttpsRules(t *testing.T) {
	fake := &fakeControl{egressPolicy: &ateapipb.EgressPolicy{
		Metadata: &ateapipb.ResourceMetadata{Atespace: "space", Name: "default", Uid: "policy-uid", Version: 3},
		Rules: []*ateapipb.EgressRule{{
			Https: &ateapipb.HttpsRule{
				Hostnames: []string{"memory.example.com"},
				Ports:     &ateapipb.Ports{Numbers: []int32{443}},
				Effects: &ateapipb.HttpRuleEffects{ReplaceHeaders: []*ateapipb.CredentialHeader{{
					Header:   "Authorization",
					Prefix:   "Bearer ",
					ActorJwt: &ateapipb.ActorJwtSource{Audiences: []string{"vela-memory"}, ExpirationSeconds: 600},
				}}},
			},
		}},
	}}
	client := startFake(t, fake)
	policy, err := client.GetActorEgressPolicy(context.Background(), "space", "agg-name")
	if err != nil {
		t.Fatal(err)
	}
	if len(policy.Rules) != 1 || policy.Rules[0].Https == nil {
		t.Fatalf("policy rules = %+v", policy.Rules)
	}
	https := policy.Rules[0].Https
	if https.Hostnames[0] != "memory.example.com" || https.Ports.Numbers[0] != 443 {
		t.Fatalf("https rule = %+v", https)
	}
	if header := https.Effects.ReplaceHeaders[0]; header.ActorJwt == nil || header.ActorJwt.Audiences[0] != "vela-memory" {
		t.Fatalf("credential header = %+v", header)
	}
	// credentialUri in a read-back policy is unsupported and fails closed.
	fake.egressPolicy.Rules[0].GetHttps().GetEffects().GetReplaceHeaders()[0].CredentialUri = "ate-secret://p/n/t"
	fake.egressPolicy.Rules[0].GetHttps().GetEffects().GetReplaceHeaders()[0].ActorJwt = nil
	if _, err := client.GetActorEgressPolicy(context.Background(), "space", "agg-name"); err == nil {
		t.Fatal("credentialUri policy accepted")
	}
}
