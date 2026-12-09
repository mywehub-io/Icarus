package svid

import (
	"context"
	"net/http"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// DeploymentHeader names the deployment a runner call is made for. The internal gateway reads it,
// with the certificate's runner id, when it mints a run passport for that deployment. It grants
// nothing by itself: a passport is minted only for a deployment assigned to the runner the
// certificate names, and the gateway removes the header after minting.
const DeploymentHeader = "x-wehub-deployment-id"

type deploymentKey struct{}

// WithDeployment returns a context that makes the interceptors and the round tripper below send
// DeploymentHeader with id. An empty id sends nothing.
func WithDeployment(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, deploymentKey{}, id)
}

// DeploymentFrom returns the id WithDeployment stored, or "".
func DeploymentFrom(ctx context.Context) string {
	v, _ := ctx.Value(deploymentKey{}).(string)
	return v
}

func withDeploymentMD(ctx context.Context) context.Context {
	if id := DeploymentFrom(ctx); id != "" {
		return metadata.AppendToOutgoingContext(ctx, DeploymentHeader, id)
	}
	return ctx
}

// UnaryDeploymentInterceptor sends DeploymentHeader on unary calls whose context carries one.
func UnaryDeploymentInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return invoker(withDeploymentMD(ctx), method, req, reply, cc, opts...)
	}
}

// StreamDeploymentInterceptor sends DeploymentHeader on streams whose context carries one.
func StreamDeploymentInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		return streamer(withDeploymentMD(ctx), desc, cc, method, opts...)
	}
}

// DeploymentTransport sets DeploymentHeader on HTTP requests whose context carries one. Base
// defaults to http.DefaultTransport.
type DeploymentTransport struct {
	Base http.RoundTripper
}

// RoundTrip implements http.RoundTripper. It clones the request before setting the header.
func (t DeploymentTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	if id := DeploymentFrom(req.Context()); id != "" {
		req = req.Clone(req.Context())
		req.Header.Set(DeploymentHeader, id)
	}
	return base.RoundTrip(req)
}
