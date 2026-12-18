package evalhost

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/structpb"
)

type orderRPCReceipt struct {
	count, version                           int
	order, marker, run, session, agent, user string
}
type platformOrderRPC struct {
	spec   api.RemoteToolSpec
	server *grpc.Server
	mu     sync.Mutex
	seen   orderRPCReceipt
}

func (p *platformOrderRPC) close()                   { p.server.Stop() }
func (p *platformOrderRPC) receipt() orderRPCReceipt { p.mu.Lock(); defer p.mu.Unlock(); return p.seen }

func newPlatformOrderRPC(signer *identity.Authority, app string) (*platformOrderRPC, error) {
	jwks, err := signer.EdgePublicJWKS()
	if err != nil {
		return nil, err
	}
	verifier, err := identity.NewRemotePassportVerifier(jwks)
	if err != nil {
		return nil, err
	}
	common := protodesc.ToFileDescriptorProto(structpb.File_google_protobuf_struct_proto)
	file := &descriptorpb.FileDescriptorProto{Name: proto.String("lamp_eval_orders.proto"), Package: proto.String("eval.orders"), Syntax: proto.String("proto3"), Dependency: []string{common.GetName()},
		Service: []*descriptorpb.ServiceDescriptorProto{{Name: proto.String("Orders"), Method: []*descriptorpb.MethodDescriptorProto{{Name: proto.String("Lookup"), InputType: proto.String(".google.protobuf.Struct"), OutputType: proto.String(".google.protobuf.Struct")}}}}}
	raw, err := proto.Marshal(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{common, file}})
	if err != nil {
		return nil, err
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	const method = "/eval.orders.Orders/Lookup"
	spec := api.RemoteToolSpec{Name: "order_status", Description: "Read the status of an order.", Type: api.RemoteGRPC, GRPCTarget: lis.Addr().String(), FullMethod: method,
		DescriptorSetBase64: base64.StdEncoding.EncodeToString(raw), ParametersSchema: []byte(`{"type":"object","properties":{"order_id":{"type":"string"}},"required":["order_id"],"additionalProperties":false}`), SideEffectClass: api.ReadOnly}
	p := &platformOrderRPC{spec: spec, server: grpc.NewServer()}
	p.server.RegisterService(&grpc.ServiceDesc{ServiceName: "eval.orders.Orders", HandlerType: (*any)(nil), Methods: []grpc.MethodDesc{{MethodName: "Lookup", Handler: func(_ any, ctx context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
		var q structpb.Struct
		if err := decode(&q); err != nil {
			return nil, err
		}
		md, _ := metadata.FromIncomingContext(ctx)
		claims, err := verifier.VerifyRemotePassport(strings.Join(md.Get("x-lamp-agent-passport"), ","), "grpc://"+spec.GRPCTarget+method, spec.Name)
		if err != nil || claims.AppID != app || claims.ActorID != "editor" || claims.ActorType != "HUMAN" {
			return nil, errors.New("unauthorized benchmark order lookup")
		}
		order := q.GetFields()["order_id"].GetStringValue()
		p.mu.Lock()
		defer p.mu.Unlock()
		shipment := sha256.Sum256([]byte("benchmark-warehouse:" + order))
		p.seen = orderRPCReceipt{count: p.seen.count + 1, version: claims.AgentVersion, order: order, marker: fmt.Sprintf("shipment-%x", shipment[:8]), run: claims.Act.RunID, session: claims.SessionID, agent: claims.AgentID, user: claims.UserID}
		return structpb.NewStruct(map[string]any{"order_id": order, "shipment": p.seen.marker})
	}}}}, nil)
	go p.server.Serve(lis)
	return p, nil
}
