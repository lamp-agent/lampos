package remote

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	reflectv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

const maxDescriptorBytes = 1 << 20

type methodSchema struct {
	method protoreflect.MethodDescriptor
	types  *dynamicpb.Types
}

// The destination is pinned to one method. Cache at most one descriptor graph
// per approved endpoint, and periodically refresh descriptors obtained via reflection.
type methodCache struct {
	mu      sync.Mutex
	key     [32]byte
	value   methodSchema
	expires time.Time
}

func methodNames(full string) (protoreflect.FullName, protoreflect.Name, error) {
	s, m, ok := strings.Cut(strings.TrimPrefix(full, "/"), "/")
	service, method := protoreflect.FullName(s), protoreflect.Name(m)
	if !ok || !service.IsValid() || !method.IsValid() {
		return "", "", api.ErrInvalid
	}
	return service, method, nil
}

func (b *Bridge) connection(e *endpoint, s api.RemoteToolSpec) (*grpc.ClientConn, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, errClosed
	}
	if e.conn != nil {
		return e.conn, nil
	}
	var creds credentials.TransportCredentials = insecure.NewCredentials()
	if s.TLSEnabled {
		creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	}
	cc, err := grpc.NewClient("passthrough:///"+s.GRPCTarget,
		grpc.WithTransportCredentials(creds), grpc.WithNoProxy(), grpc.WithDisableRetry(), grpc.WithDisableServiceConfig(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxWireBytes), grpc.MaxCallSendMsgSize(maxWireBytes)))
	if err != nil {
		return nil, fmt.Errorf("%w: invalid remote gRPC target", api.ErrToolNotDispatched)
	}
	e.conn = cc
	return cc, nil
}

func grpcHealth(err error) health {
	switch status.Code(err) {
	case codes.Unavailable, codes.Internal, codes.Unknown, codes.DataLoss, codes.DeadlineExceeded, codes.ResourceExhausted:
		return failed
	}
	return healthy
}

func (b *Bridge) grpcCall(ctx context.Context, s api.RemoteToolSpec, raw string, e *endpoint, args json.RawMessage, passport, key string) (json.RawMessage, health, error) {
	cc, err := b.connection(e, s)
	if err != nil {
		return nil, ignored, err
	}
	// Replace inherited outgoing metadata. Only these method-scoped credentials
	// can leave the runtime. Reflection is bounded by the same context deadline.
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs("x-lamp-agent-passport", passport, "x-lamp-idempotency-key", key))
	schema, err := e.schema.resolve(ctx, cc, s)
	if err != nil {
		if errors.Is(err, api.ErrInvalid) {
			return nil, ignored, err
		}
		return nil, grpcHealth(err), fault.New(fault.TransientUpstream, api.ErrToolNotDispatched)
	}
	input := dynamicpb.NewMessage(schema.method.Input())
	if err := (protojson.UnmarshalOptions{Resolver: schema.types, RecursionLimit: 64}).Unmarshal(args, input); err != nil {
		return nil, ignored, api.ErrInvalid
	}
	headers, err := b.headers(s.Headers, raw)
	if err != nil {
		return nil, ignored, err
	}
	for k, v := range headers {
		ctx = metadata.AppendToOutgoingContext(ctx, strings.ToLower(k), v)
	}
	output := dynamicpb.NewMessage(schema.method.Output())
	method := "/" + strings.TrimPrefix(s.FullMethod, "/")
	if err := defcon.CheckExternalTool(s.SideEffectClass); err != nil {
		return nil, ignored, err
	}
	if err := cc.Invoke(ctx, method, input, output); err != nil {
		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded:
			return nil, failed, fault.New(fault.TransientUpstream, nil)
		case codes.ResourceExhausted:
			return nil, ignored, fault.Limit(time.Second, nil)
		case codes.Unauthenticated, codes.PermissionDenied:
			return nil, healthy, fault.New(fault.PolicyViolation, nil)
		case codes.InvalidArgument:
			return nil, healthy, fault.New(fault.CognitiveRecoverable, nil)
		default:
			return nil, grpcHealth(err), fault.New(fault.InternalInvariant, nil)
		}
	}
	encoded, err := (protojson.MarshalOptions{Resolver: schema.types}).Marshal(output)
	if err != nil || len(encoded) > maxWireBytes {
		return nil, healthy, errors.New("remote gRPC result exceeds JSON contract")
	}
	return encoded, healthy, nil
}

func (c *methodCache) resolve(ctx context.Context, cc *grpc.ClientConn, s api.RemoteToolSpec) (methodSchema, error) {
	service, method, err := methodNames(s.FullMethod)
	if err != nil {
		return methodSchema{}, err
	}
	if len(s.DescriptorSetBase64) > base64.StdEncoding.EncodedLen(maxDescriptorBytes) {
		return methodSchema{}, api.ErrInvalid
	}
	key := sha256.Sum256([]byte(s.DescriptorSetBase64))
	c.mu.Lock()
	if c.value.method != nil && key == c.key && (c.expires.IsZero() || time.Now().Before(c.expires)) {
		v := c.value
		c.mu.Unlock()
		return v, nil
	}
	c.mu.Unlock()
	var set *descriptorpb.FileDescriptorSet
	var expires time.Time
	if s.DescriptorSetBase64 == "" {
		set, err = reflectedFiles(ctx, cc, service)
		if err != nil {
			return methodSchema{}, err
		}
		expires = time.Now().Add(5 * time.Minute)
	} else {
		set, err = decodeSet(s.DescriptorSetBase64)
		if err != nil {
			return methodSchema{}, err
		}
	}
	v, err := compileMethod(set, service, method)
	if err != nil {
		return methodSchema{}, err
	}
	c.mu.Lock()
	c.value, c.expires, c.key = v, expires, key
	c.mu.Unlock()
	return v, nil
}

// ValidateDescriptor verifies a published descriptor locally. Reflection-only
// contracts resolve against the approved server during invocation.
func ValidateDescriptor(s api.RemoteToolSpec) error {
	if s.Type != api.RemoteGRPC || s.DescriptorSetBase64 == "" {
		return nil
	}
	service, method, err := methodNames(s.FullMethod)
	if err != nil {
		return err
	}
	set, err := decodeSet(s.DescriptorSetBase64)
	if err != nil {
		return err
	}
	_, err = compileMethod(set, service, method)
	return err
}

func decodeSet(encoded string) (*descriptorpb.FileDescriptorSet, error) {
	if len(encoded) > base64.StdEncoding.EncodedLen(maxDescriptorBytes) {
		return nil, api.ErrInvalid
	}
	raw, err := base64.StdEncoding.DecodeString(encoded)
	set := &descriptorpb.FileDescriptorSet{}
	if err != nil || len(raw) > maxDescriptorBytes || (proto.UnmarshalOptions{RecursionLimit: 64}).Unmarshal(raw, set) != nil {
		return nil, api.ErrInvalid
	}
	return set, nil
}

func compileMethod(set *descriptorpb.FileDescriptorSet, service protoreflect.FullName, method protoreflect.Name) (methodSchema, error) {
	if len(set.File) == 0 || len(set.File) > 128 {
		return methodSchema{}, api.ErrInvalid
	}
	files, err := protodesc.NewFiles(set)
	if err != nil {
		return methodSchema{}, api.ErrInvalid
	}
	d, err := files.FindDescriptorByName(service)
	svc, ok := d.(protoreflect.ServiceDescriptor)
	if err != nil || !ok {
		return methodSchema{}, api.ErrInvalid
	}
	m := svc.Methods().ByName(method)
	if m == nil || m.IsStreamingClient() || m.IsStreamingServer() {
		return methodSchema{}, api.ErrInvalid
	}
	return methodSchema{method: m, types: dynamicpb.NewTypes(files)}, nil
}

func reflectedFiles(ctx context.Context, cc *grpc.ClientConn, service protoreflect.FullName) (*descriptorpb.FileDescriptorSet, error) {
	stream, err := reflectv1.NewServerReflectionClient(cc).ServerReflectionInfo(ctx, grpc.MaxCallRecvMsgSize(maxDescriptorBytes+4096))
	if err != nil {
		return nil, err
	}
	defer stream.CloseSend()
	set := &descriptorpb.FileDescriptorSet{}
	seen := map[string]bool{}
	total := 0
	query := func(q *reflectv1.ServerReflectionRequest) error {
		if err := stream.Send(q); err != nil {
			return err
		}
		reply, err := stream.Recv()
		if err != nil {
			return err
		}
		if f := reply.GetErrorResponse(); f != nil {
			return status.Error(codes.Code(f.ErrorCode), "reflection request failed")
		}
		fd := reply.GetFileDescriptorResponse()
		if fd == nil || len(fd.FileDescriptorProto) == 0 || len(fd.FileDescriptorProto) > 128 {
			return api.ErrInvalid
		}
		for _, b := range fd.FileDescriptorProto {
			total += len(b)
			if total > maxDescriptorBytes {
				return api.ErrInvalid
			}
			file := &descriptorpb.FileDescriptorProto{}
			if (proto.UnmarshalOptions{RecursionLimit: 64}).Unmarshal(b, file) != nil || file.GetName() == "" {
				return api.ErrInvalid
			}
			if !seen[file.GetName()] {
				if len(set.File) >= 128 {
					return api.ErrInvalid
				}
				seen[file.GetName()] = true
				set.File = append(set.File, file)
			}
		}
		return nil
	}
	if err := query(&reflectv1.ServerReflectionRequest{MessageRequest: &reflectv1.ServerReflectionRequest_FileContainingSymbol{FileContainingSymbol: string(service)}}); err != nil {
		return nil, err
	}
	for i := 0; i < len(set.File); i++ {
		for _, dep := range set.File[i].Dependency {
			if seen[dep] {
				continue
			}
			if err := query(&reflectv1.ServerReflectionRequest{MessageRequest: &reflectv1.ServerReflectionRequest_FileByFilename{FileByFilename: dep}}); err != nil {
				return nil, err
			}
			if !seen[dep] {
				return nil, api.ErrInvalid
			}
		}
	}
	return set, nil
}
