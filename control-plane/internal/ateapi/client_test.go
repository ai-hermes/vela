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
			Metadata: &ateapipb.ResourceMetadata{Atespace: "space", Name: "agg-name", Uid: "uid-existing"},
			Status:   &ateapipb.ActorStatus{State: ateapipb.ActorState_ACTOR_STATE_SUSPENDED},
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
