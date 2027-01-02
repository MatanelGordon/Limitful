module example.com/limitfuldx

go 1.27.0

require (
	github.com/MatanelGordon/Limitful/go v0.0.0
	github.com/MatanelGordon/Limitful/go/grpc v0.0.0
	github.com/MatanelGordon/Limitful/go/opentelemetry v0.0.0
	github.com/MatanelGordon/Limitful/go/prometheus v0.0.0
	github.com/MatanelGordon/Limitful/go/redis v0.0.0
	github.com/prometheus/client_golang v1.25.0
	github.com/redis/go-redis/v9 v9.24.1
	github.com/sourcegraph/conc v0.3.0
	go.opentelemetry.io/otel/metric v1.48.0
	go.opentelemetry.io/otel/trace v1.48.0
	golang.org/x/sync v0.25.0
	google.golang.org/grpc v1.86.0
)

require (
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.72.0 // indirect
	github.com/prometheus/procfs v0.22.0 // indirect
	go.opentelemetry.io/otel v1.48.0 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	go.uber.org/multierr v1.9.0 // indirect
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/MatanelGordon/Limitful/go => ../../../../go

replace github.com/MatanelGordon/Limitful/go/redis => ../../../../go/redis

replace github.com/MatanelGordon/Limitful/go/opentelemetry => ../../../../go/opentelemetry

replace github.com/MatanelGordon/Limitful/go/grpc => ../../../../go/grpc

replace github.com/MatanelGordon/Limitful/go/prometheus => ../../../../go/prometheus
