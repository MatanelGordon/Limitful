module github.com/MatanelGordon/Limitful/go/opentelemetry

go 1.26.0

require (
	github.com/MatanelGordon/Limitful/go v0.0.0
	go.opentelemetry.io/otel/metric v1.48.0
	go.opentelemetry.io/otel/trace v1.48.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	go.opentelemetry.io/otel v1.48.0 // indirect
)

replace github.com/MatanelGordon/Limitful/go => ../limitful
