package grpc

import (
	"github.com/MatanelGordon/Limitful/go"
	"google.golang.org/grpc"
)

func UnaryServerInterceptor(c limitful.Controller) grpc.UnaryServerInterceptor {
	panic("unimplemented")
}

func UnaryClientInterceptor(c limitful.Controller) grpc.UnaryClientInterceptor {
	panic("unimplemented")
}

func StreamServerInterceptor(c limitful.Controller) grpc.StreamServerInterceptor {
	panic("unimplemented")
}
