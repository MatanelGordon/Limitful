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

## Not Go

```sh
go vet ./...
```
