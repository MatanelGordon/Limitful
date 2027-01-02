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

## Helper

<!-- dx: helper double -->
```go
package examples

func double(n int) int { return 2 * n }
```

## Uses the helper

<!-- dx: uses double, test double -->
```go
package examples

func four() int { return double(2) }
```

## Wrong behavior

```go
package examples

import (
	"context"
	"testing"

	"github.com/MatanelGordon/Limitful/go"
)

func TestNeverRuns(t *testing.T) {
	c, err := limitful.NewRateController(1)
	if err != nil {
		t.Fatal(err)
	}
	c.Close(limitful.Drain)
	if err := c.Do(t.Context(), func(context.Context) error { return nil }); err != nil {
		t.Error(err)
	}
}
```

## Pending

```go
package examples

import "testing"

func TestNotBuiltYet(t *testing.T) { t.Error("not built yet") }
```

## Not Go

```sh
go vet ./...
```
