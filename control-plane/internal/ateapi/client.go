package ateapi

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	ateapipb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"google.golang.org/grpc"
	_ "google.golang.org/grpc/balancer/roundrobin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

var (
	ErrAlreadyExists    = errors.New("ateapi: already exists")
	ErrPermissionDenied = errors.New("ateapi: permission denied")
	ErrCapacity         = errors.New("ateapi: capacity exhausted")
	ErrUnavailable      = errors.New("ateapi: unavailable")
	ErrUnauthenticated  = fmt.Errorf("%w: unauthenticated", ErrUnavailable)
	ErrNotFound         = errors.New("ateapi: not found")
	ErrInvalidArgument  = errors.New("ateapi: invalid argument")
	ErrUnknown          = errors.New("ateapi: request failed")
)

// Actor is the control-plane view of an ate-api Actor.
type Actor struct {
	Atespace         string
	Name             string
	UID              string
	State            string
	WorkerName       string
	TemplateAtespace string
	TemplateName     string
}

// EgressPolicy is the control-plane view of an Actor's default egress policy.
// UID and Version are the optimistic-concurrency preconditions required by
// UpdateActorEgressPolicy.
type EgressPolicy struct {
	Atespace string
	Name     string
	UID      string
	Version  int64
	Rules    []EgressRule
}

// Egress rule types are shared with the cluster profile configuration.
type (
	EgressRule          = actor.EgressRule
	TlsPassthroughRule  = actor.TlsPassthroughRule
	EgressPorts         = actor.EgressPorts
	HttpsRule           = actor.HttpsRule
	HttpsEffects        = actor.HttpsEffects
	CredentialHeader    = actor.CredentialHeader
	ActorJwtSource      = actor.ActorJwtSource
	TokenExchangeSource = actor.TokenExchangeSource
	FormEntry           = actor.FormEntry
)

type Client struct {
	conn            *grpc.ClientConn
	rpc             ateapipb.ControlClient
	addr            string
	imageVolumeSwap bool
}

// NewClient builds a lazy gRPC client for ate-api. The connection is
// established on the first RPC, so an unreachable ate-api does not block
// control-plane startup.
func NewClient(addr, serverName string, material *actor.RouterTLS) (*Client, error) {
	if addr == "" || serverName == "" {
		return nil, errors.New("ate-api address and server name are required")
	}
	if material == nil {
		return nil, errors.New("ate-api TLS material is required")
	}
	// Validate the projected TLS files once at startup.
	if _, err := material.Config(serverName); err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient("dns:///"+addr,
		grpc.WithTransportCredentials(&rotatingTLS{material: material, serverName: serverName}),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
	)
	if err != nil {
		return nil, fmt.Errorf("create ate-api client: %w", err)
	}
	return newClient(conn, addr), nil
}

func newClient(conn *grpc.ClientConn, addr string) *Client {
	return &Client{conn: conn, rpc: ateapipb.NewControlClient(conn), addr: addr,
		imageVolumeSwap: os.Getenv("SUBSTRATE_IMAGE_VOLUME_SWAP") == "enabled"}
}

func (c *Client) Addr() string { return c.addr }

func (c *Client) Close() {
	if c.conn != nil {
		_ = c.conn.Close()
	}
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
		return fmt.Errorf("%w: %v", ErrUnknown, err)
	}
	var sentinel error
	switch st.Code() {
	case codes.AlreadyExists:
		sentinel = ErrAlreadyExists
	case codes.PermissionDenied:
		sentinel = ErrPermissionDenied
	case codes.Unauthenticated:
		sentinel = ErrUnauthenticated
	case codes.ResourceExhausted:
		sentinel = ErrCapacity
	case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted:
		sentinel = ErrUnavailable
	case codes.NotFound:
		sentinel = ErrNotFound
	case codes.InvalidArgument:
		sentinel = ErrInvalidArgument
	default:
		sentinel = ErrUnknown
	}
	return fmt.Errorf("%w: %s", sentinel, st.Message())
}

func actorFromProto(actor *ateapipb.Actor, atespace, name string) (Actor, error) {
	if actor == nil || actor.GetMetadata() == nil {
		return Actor{}, errors.New("ate-api returned an actor without metadata")
	}
	metadata := actor.GetMetadata()
	if metadata.GetAtespace() != atespace || metadata.GetName() != name {
		return Actor{}, fmt.Errorf("ate-api returned unexpected actor identity %q/%q", metadata.GetAtespace(), metadata.GetName())
	}
	if metadata.GetUid() == "" {
		return Actor{}, errors.New("ate-api returned an actor without uid")
	}
	state := actor.GetStatus().GetState().String()
	return Actor{
		Atespace: metadata.GetAtespace(), Name: metadata.GetName(),
		UID: metadata.GetUid(), State: state,
		WorkerName:       actor.GetStatus().GetWorkerAssignment().GetWorker().GetName(),
		TemplateAtespace: actor.GetActorTemplate().GetAtespace(),
		TemplateName:     actor.GetActorTemplate().GetName(),
	}, nil
}

func (c *Client) GetActor(ctx context.Context, atespace, name string) (Actor, error) {
	if atespace == "" || name == "" {
		return Actor{}, fmt.Errorf("%w: atespace and name are required", ErrInvalidArgument)
	}
	if err := actor.CheckLease(ctx); err != nil {
		return Actor{}, err
	}
	actor, err := c.rpc.GetActor(ctx, &ateapipb.GetActorRequest{
		Actor: &ateapipb.ObjectRef{Atespace: atespace, Name: name},
	})
	if err != nil {
		return Actor{}, mapError(err)
	}
	return actorFromProto(actor, atespace, name)
}

func (c *Client) CreateActor(ctx context.Context, atespace, name, templateName string) (Actor, error) {
	if atespace == "" || name == "" || templateName == "" {
		return Actor{}, fmt.Errorf("%w: atespace, name and template are required", ErrInvalidArgument)
	}
	actor, err := c.rpc.CreateActor(ctx, &ateapipb.CreateActorRequest{
		Actor: &ateapipb.Actor{
			Metadata:      &ateapipb.ResourceMetadata{Atespace: atespace, Name: name},
			ActorTemplate: &ateapipb.ObjectRef{Atespace: atespace, Name: templateName},
		},
	})
	if err != nil {
		mapped := mapError(err)
		if errors.Is(mapped, ErrAlreadyExists) {
			return c.GetActor(ctx, atespace, name)
		}
		return Actor{}, mapped
	}
	return actorFromProto(actor, atespace, name)
}

func protoEgressRules(rules []actor.EgressRule) ([]*ateapipb.EgressRule, error) {
	if len(rules) == 0 {
		return nil, fmt.Errorf("%w: egress rules are required", ErrInvalidArgument)
	}
	if err := actor.ValidateEgressRules(rules); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}
	protoRules := make([]*ateapipb.EgressRule, 0, len(rules))
	for _, rule := range rules {
		switch {
		case rule.TlsPassthrough != nil:
			protoRules = append(protoRules, &ateapipb.EgressRule{
				TlsPassthrough: &ateapipb.TlsPassthroughRule{
					Hostnames: append([]string(nil), rule.TlsPassthrough.Hostnames...),
					Ports:     &ateapipb.Ports{Numbers: append([]int32(nil), rule.TlsPassthrough.Ports.Numbers...)},
				},
			})
		case rule.Https != nil:
			protoRules = append(protoRules, &ateapipb.EgressRule{Https: protoHttpsRule(rule.Https)})
		}
	}
	return protoRules, nil
}

func protoHttpsRule(rule *actor.HttpsRule) *ateapipb.HttpsRule {
	out := &ateapipb.HttpsRule{Hostnames: append([]string(nil), rule.Hostnames...)}
	if rule.Ports != nil {
		out.Ports = &ateapipb.Ports{Numbers: append([]int32(nil), rule.Ports.Numbers...)}
	}
	out.Effects = &ateapipb.HttpRuleEffects{ReplaceHeaders: make([]*ateapipb.CredentialHeader, 0, len(rule.Effects.ReplaceHeaders))}
	for _, header := range rule.Effects.ReplaceHeaders {
		out.Effects.ReplaceHeaders = append(out.Effects.ReplaceHeaders, protoCredentialHeader(header))
	}
	return out
}

func protoActorJwt(source *actor.ActorJwtSource) *ateapipb.ActorJwtSource {
	return &ateapipb.ActorJwtSource{
		Audiences:         append([]string(nil), source.Audiences...),
		ExpirationSeconds: source.ExpirationSeconds,
	}
}

func protoCredentialHeader(header actor.CredentialHeader) *ateapipb.CredentialHeader {
	out := &ateapipb.CredentialHeader{Header: header.Header, Prefix: header.Prefix}
	if header.ActorJwt != nil {
		out.ActorJwt = protoActorJwt(header.ActorJwt)
	}
	if header.TokenExchange != nil {
		exchange := header.TokenExchange
		out.TokenExchange = &ateapipb.TokenExchangeSource{
			TokenUrl:           exchange.TokenUrl,
			SubjectActorJwt:    protoActorJwt(exchange.SubjectActorJwt),
			Resources:          append([]string(nil), exchange.Resources...),
			Audiences:          append([]string(nil), exchange.Audiences...),
			Scopes:             append([]string(nil), exchange.Scopes...),
			RequestedTokenType: exchange.RequestedTokenType,
		}
		for _, param := range exchange.AdditionalParameters {
			out.TokenExchange.AdditionalParameters = append(out.TokenExchange.AdditionalParameters,
				&ateapipb.FormEntry{Key: param.Key, Value: param.Value})
		}
	}
	return out
}

func egressPolicyFromProto(policy *ateapipb.EgressPolicy, atespace string) (EgressPolicy, error) {
	if policy == nil || policy.GetMetadata() == nil {
		return EgressPolicy{}, errors.New("ate-api returned an egress policy without metadata")
	}
	metadata := policy.GetMetadata()
	if metadata.GetAtespace() != atespace || metadata.GetName() != "default" {
		return EgressPolicy{}, fmt.Errorf("ate-api returned unexpected egress policy identity %q/%q", metadata.GetAtespace(), metadata.GetName())
	}
	if metadata.GetUid() == "" || metadata.GetVersion() < 1 {
		return EgressPolicy{}, errors.New("ate-api returned an egress policy without uid or version")
	}
	result := EgressPolicy{
		Atespace: metadata.GetAtespace(), Name: metadata.GetName(),
		UID: metadata.GetUid(), Version: metadata.GetVersion(),
	}
	for _, rule := range policy.GetRules() {
		switch {
		case rule.GetTlsPassthrough() != nil:
			tls := rule.GetTlsPassthrough()
			result.Rules = append(result.Rules, actor.EgressRule{
				TlsPassthrough: &actor.TlsPassthroughRule{
					Hostnames: append([]string(nil), tls.GetHostnames()...),
					Ports:     actor.EgressPorts{Numbers: append([]int32(nil), tls.GetPorts().GetNumbers()...)},
				},
			})
		case rule.GetHttps() != nil:
			https, err := httpsRuleFromProto(rule.GetHttps())
			if err != nil {
				return EgressPolicy{}, err
			}
			result.Rules = append(result.Rules, actor.EgressRule{Https: https})
		default:
			return EgressPolicy{}, errors.New("ate-api returned an unsupported egress rule")
		}
	}
	return result, nil
}

func httpsRuleFromProto(rule *ateapipb.HttpsRule) (*actor.HttpsRule, error) {
	out := &actor.HttpsRule{Hostnames: append([]string(nil), rule.GetHostnames()...)}
	if ports := rule.GetPorts(); ports != nil && len(ports.GetNumbers()) > 0 {
		out.Ports = &actor.EgressPorts{Numbers: append([]int32(nil), ports.GetNumbers()...)}
	}
	if effects := rule.GetEffects(); effects != nil {
		for _, header := range effects.GetReplaceHeaders() {
			if header.GetCredentialUri() != "" {
				return nil, errors.New("ate-api returned an unsupported egress rule (credentialUri)")
			}
			converted := actor.CredentialHeader{Header: header.GetHeader(), Prefix: header.GetPrefix()}
			if source := header.GetActorJwt(); source != nil {
				converted.ActorJwt = &actor.ActorJwtSource{
					Audiences:         append([]string(nil), source.GetAudiences()...),
					ExpirationSeconds: source.GetExpirationSeconds(),
				}
			}
			if exchange := header.GetTokenExchange(); exchange != nil {
				te := &actor.TokenExchangeSource{
					TokenUrl:           exchange.GetTokenUrl(),
					Resources:          append([]string(nil), exchange.GetResources()...),
					Audiences:          append([]string(nil), exchange.GetAudiences()...),
					Scopes:             append([]string(nil), exchange.GetScopes()...),
					RequestedTokenType: exchange.GetRequestedTokenType(),
				}
				if source := exchange.GetSubjectActorJwt(); source != nil {
					te.SubjectActorJwt = &actor.ActorJwtSource{
						Audiences:         append([]string(nil), source.GetAudiences()...),
						ExpirationSeconds: source.GetExpirationSeconds(),
					}
				}
				for _, param := range exchange.GetAdditionalParameters() {
					te.AdditionalParameters = append(te.AdditionalParameters,
						actor.FormEntry{Key: param.GetKey(), Value: param.GetValue()})
				}
				converted.TokenExchange = te
			}
			out.Effects.ReplaceHeaders = append(out.Effects.ReplaceHeaders, converted)
		}
	}
	return out, nil
}

func (c *Client) CreateActorEgressPolicy(ctx context.Context, atespace, actorName string, rules []actor.EgressRule) error {
	if atespace == "" || actorName == "" {
		return fmt.Errorf("%w: atespace and actor name are required", ErrInvalidArgument)
	}
	protoRules, err := protoEgressRules(rules)
	if err != nil {
		return err
	}
	_, err = c.rpc.CreateActorEgressPolicy(ctx, &ateapipb.CreateActorEgressPolicyRequest{
		Actor: &ateapipb.ObjectRef{Atespace: atespace, Name: actorName},
		EgressPolicy: &ateapipb.EgressPolicy{
			Metadata: &ateapipb.ResourceMetadata{Atespace: atespace, Name: "default"},
			Rules:    protoRules,
		},
	})
	if err != nil {
		mapped := mapError(err)
		if errors.Is(mapped, ErrAlreadyExists) {
			return nil
		}
		return mapped
	}
	return nil
}

func (c *Client) GetActorEgressPolicy(ctx context.Context, atespace, actorName string) (EgressPolicy, error) {
	if atespace == "" || actorName == "" {
		return EgressPolicy{}, fmt.Errorf("%w: atespace and actor name are required", ErrInvalidArgument)
	}
	if err := actor.CheckLease(ctx); err != nil {
		return EgressPolicy{}, err
	}
	policy, err := c.rpc.GetActorEgressPolicy(ctx, &ateapipb.GetActorEgressPolicyRequest{
		Actor: &ateapipb.ObjectRef{Atespace: atespace, Name: actorName},
		Name:  "default",
	})
	if err != nil {
		return EgressPolicy{}, mapError(err)
	}
	return egressPolicyFromProto(policy, atespace)
}

// UpdateActorEgressPolicy replaces an Actor's default egress policy. It first
// reads the current policy so the update carries the required metadata UID and
// version preconditions; an ABORTED conflict is mapped to ErrUnavailable so
// callers retry on the next reconciliation pass.
func (c *Client) UpdateActorEgressPolicy(ctx context.Context, atespace, actorName string, rules []actor.EgressRule) error {
	if atespace == "" || actorName == "" {
		return fmt.Errorf("%w: atespace and actor name are required", ErrInvalidArgument)
	}
	protoRules, err := protoEgressRules(rules)
	if err != nil {
		return err
	}
	current, err := c.GetActorEgressPolicy(ctx, atespace, actorName)
	if err != nil {
		return err
	}
	if err := actor.CheckLease(ctx); err != nil {
		return err
	}
	_, err = c.rpc.UpdateActorEgressPolicy(ctx, &ateapipb.UpdateActorEgressPolicyRequest{
		Actor: &ateapipb.ObjectRef{Atespace: atespace, Name: actorName},
		EgressPolicy: &ateapipb.EgressPolicy{
			Metadata: &ateapipb.ResourceMetadata{
				Atespace: current.Atespace, Name: current.Name,
				Uid: current.UID, Version: current.Version,
			},
			Rules: protoRules,
		},
	})
	if err != nil {
		return mapError(err)
	}
	return nil
}

func (c *Client) SuspendActor(ctx context.Context, atespace, name string) (Actor, error) {
	if atespace == "" || name == "" {
		return Actor{}, fmt.Errorf("%w: atespace and name are required", ErrInvalidArgument)
	}
	response, err := c.rpc.SuspendActor(ctx, &ateapipb.SuspendActorRequest{
		Actor: &ateapipb.ObjectRef{Atespace: atespace, Name: name},
	})
	if err != nil {
		return Actor{}, mapError(err)
	}
	suspended, err := actorFromProto(response.GetActor(), atespace, name)
	if err != nil {
		return Actor{}, err
	}
	state := response.GetActor().GetStatus().GetState()
	if state != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		return Actor{}, fmt.Errorf("actor %s/%s suspend returned state %s", atespace, name, state.String())
	}
	return suspended, nil
}

func (c *Client) ResumeActor(ctx context.Context, atespace, name string) (Actor, bool, error) {
	if atespace == "" || name == "" {
		return Actor{}, false, fmt.Errorf("%w: atespace and name are required", ErrInvalidArgument)
	}
	response, err := c.rpc.ResumeActor(ctx, &ateapipb.ResumeActorRequest{
		Actor: &ateapipb.ObjectRef{Atespace: atespace, Name: name},
	})
	if err != nil {
		return Actor{}, false, mapError(err)
	}
	actor, err := actorFromProto(response.GetActor(), atespace, name)
	if err != nil {
		return Actor{}, response.GetResumed(), err
	}
	state := response.GetActor().GetStatus().GetState()
	if state != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		return Actor{}, response.GetResumed(), fmt.Errorf("actor %s/%s resume returned state %s", atespace, name, state.String())
	}
	return actor, response.GetResumed(), nil
}

func (c *Client) DeleteActor(ctx context.Context, atespace, name string) error {
	return c.deleteActor(ctx, atespace, name, nil)
}

func (c *Client) DeleteActorWithUID(ctx context.Context, atespace, name, uid string) error {
	if uid == "" {
		return fmt.Errorf("%w: Actor UID is required", ErrInvalidArgument)
	}
	return c.deleteActor(ctx, atespace, name, &ateapipb.DeleteOptions{Uid: uid})
}

func (c *Client) deleteActor(ctx context.Context, atespace, name string, options *ateapipb.DeleteOptions) error {
	if atespace == "" || name == "" {
		return fmt.Errorf("%w: atespace and name are required", ErrInvalidArgument)
	}
	if _, err := c.rpc.DeleteActor(ctx, &ateapipb.DeleteActorRequest{
		Actor:   &ateapipb.ObjectRef{Atespace: atespace, Name: name},
		Options: options,
	}); err != nil {
		return mapError(err)
	}
	return nil
}

// rotatingTLS rebuilds the TLS configuration for every handshake so rotated
// projected credential and trust bundles are picked up without restarting.
type rotatingTLS struct {
	material   *actor.RouterTLS
	serverName string
}

func (t *rotatingTLS) ClientHandshake(ctx context.Context, authority string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	config, err := t.material.Config(t.serverName)
	if err != nil {
		return nil, nil, err
	}
	return credentials.NewTLS(config).ClientHandshake(ctx, authority, rawConn)
}

func (t *rotatingTLS) ServerHandshake(net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return nil, nil, errors.New("ate-api client does not accept server handshakes")
}

func (t *rotatingTLS) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{
		SecurityProtocol: "tls",
		SecurityVersion:  "1.2",
		ServerName:       t.serverName,
	}
}

func (t *rotatingTLS) Clone() credentials.TransportCredentials {
	return &rotatingTLS{material: t.material, serverName: t.serverName}
}

func (t *rotatingTLS) OverrideServerName(serverName string) error {
	if serverName == "" {
		return errors.New("server name is required")
	}
	t.serverName = serverName
	return nil
}
