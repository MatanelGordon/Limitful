# Fixture

## Formatted and valid

```go
package examples

import "github.com/MatanelGordon/Limitful/go"

func gate() (*limitful.RateController, error) {
	return limitful.NewRateController(8, limitful.WithMaxQueued(100))
}
```

## Bad format

```go
package examples

func  f() {}
```

## Type error

```go
package examples

import "github.com/MatanelGordon/Limitful/go"

func g() { limitful.NewRateController("eight") }
```

## Marked fragment

<!-- dx: fragment -->
```go
c.Do(ctx, fn)
```

## Wrong output

```go
package examples

import "fmt"

func Example_x() {
	fmt.Println("a")
	// Output: b
}
```

## Missing required setting

```go
package examples

import "github.com/MatanelGordon/Limitful/go"

func lanes() (*limitful.GroupedRateController[string], error) {
	return limitful.NewGroupedRateController([]limitful.Group[string]{
		{Name: "card", Concurrency: 6, Match: func(s string) bool { return s == "card" }},
	})
}

func hidden() (*limitful.RateController, error) {
	return limitful.NewRateController(8)
}
```

## Not Go

```sh
go vet ./...
```
