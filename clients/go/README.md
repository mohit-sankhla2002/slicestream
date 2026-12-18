# `slicestream` Go Client

Zero-dependency Go client (standard library only) for [slicestream](../../README.md) HTTP REST and DICOMweb endpoints.

## Installation

```bash
go get github.com/mohit-sankhla2002/slicestream/clients/go/slicestream
```

Or replace locally in your `go.mod`:

```go
replace github.com/mohit-sankhla2002/slicestream/clients/go => ./clients/go
```

## Usage

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/url"

	"github.com/mohit-sankhla2002/slicestream/clients/go/slicestream"
)

func main() {
	ctx := context.Background()
	client := slicestream.NewClient(
		"http://127.0.0.1:8080",
		slicestream.WithBearerToken("secret-token"),
	)

	series, err := client.ListSeries(ctx)
	if err != nil {
		log.Fatal(err)
	}

	frame, err := client.GetFrame(ctx, series[0].UID, 0)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("frame %dx%d (%d bytes)\n", frame.Info.Columns, frame.Info.Rows, len(frame.Data))

	stable := true
	studies, err := client.ListStudies(ctx, &slicestream.ListStudiesOptions{
		Stable: &stable,
		Limit:  50,
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("stable studies: %d\n", len(studies))

	q := url.Values{}
	q.Set("PatientName", "DOE*")
	matches, err := client.QIDOStudies(ctx, q)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("qido matches: %d\n", len(matches))

	rendered, err := client.WADORendered(ctx, slicestream.RenderRequest{
		StudyUID:  "1.2.3",
		SeriesUID: "1.2.3.100",
		SOPUID:    "1.2.3.100.1",
		Frames:    []int{1},
		Format:    "png",
		Window:    &slicestream.WindowParam{Center: 40, Width: 400, Function: "LINEAR"},
		Viewport:  &slicestream.ViewportParam{Width: 512, Height: 512},
		Quality:   90,
	})
	if err != nil {
		var cerr *slicestream.ClientError
		if errors.As(err, &cerr) {
			log.Fatalf("server returned %d: %s", cerr.StatusCode, cerr.Body)
		}
		log.Fatal(err)
	}
	fmt.Printf("rendered %s (%d bytes)\n", rendered.ContentType, len(rendered.Data))
}
```

## Testing

```bash
go test ./...
```
