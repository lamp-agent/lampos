# lamp wire contracts

The [Agent API](openapi/v1/agent-api.yaml) defines messages, durable controls and the neutral SSE journal. The [consumer BFF](openapi/v1/bff.yaml) defines the display stream and enrichment protocol. The [platform gateway](openapi/v1/gateway.yaml) covers login, calls, computer access and management. Internal gateway-to-runtime calls use service-authenticated HTTP with Go request and reply types at the handler.

Business applications publish their own Protobuf contracts for unary gRPC tools. lamp resolves a configured method from its supplied descriptor set or from gRPC reflection on the registered destination. The transport test calls the actual method through both paths. [Business tool configuration](../docs/adr/0012-thin-business-paas-group-im-and-dynamic-grpc-tools.md) · [Descriptor and reflection test](../harness/tools/remote/bridge_test.go)
