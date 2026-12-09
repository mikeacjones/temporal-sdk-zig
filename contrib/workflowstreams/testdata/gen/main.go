// Command gen writes the golden JSON fixtures that contrib/workflowstreams/golden_test.zig
// checks the Zig wire types against: each fixture is encoding/json's output for a value of
// the exported types of go.temporal.io/sdk/contrib/workflowstreams v0.1.1.
//
// Regenerate with `go run .` in this directory; it rewrites ../golden/*.json.
//
// The payload wire encoding (base64 of the marshaled Payload) is not exported, so
// wireData repeats the two lines of the package's codec.go. Each payload carries a single
// metadata entry, because protobuf does not fix the order of map entries.
package main

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"

	commonpb "go.temporal.io/api/common/v1"
	ws "go.temporal.io/sdk/contrib/workflowstreams"
	"google.golang.org/protobuf/proto"
)

func wireData(encoding string, data []byte) string {
	b, err := proto.Marshal(&commonpb.Payload{
		Metadata: map[string][]byte{"encoding": []byte(encoding)},
		Data:     data,
	})
	if err != nil {
		panic(err)
	}
	return base64.StdEncoding.EncodeToString(b)
}

func write(name string, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile(filepath.Join("..", "golden", name+".json"), b, 0o644); err != nil {
		panic(err)
	}
}

func main() {
	write("publish_input", ws.PublishInput{
		Items: []ws.PublishEntry{
			{Topic: "status", Data: wireData("json/plain", []byte(`"charged"`))},
			{Topic: "progress", Data: wireData("json/plain", []byte(`{"step":2,"of":5}`))},
		},
		PublisherID: "0123456789abcdef",
		Sequence:    7,
	})
	write("poll_input", ws.PollInput{Topics: []string{"status", "progress"}, FromOffset: 42})
	write("poll_result", ws.PollResult{
		Items: []ws.WireItem{
			{Topic: "status", Data: wireData("json/plain", []byte(`"shipped"`)), Offset: 42},
			{Topic: "news", Data: wireData("json/plain", []byte(`17`)), Offset: 44},
		},
		NextOffset: 45,
		MoreReady:  true,
	})
	write("state", ws.WorkflowStreamState{
		Log: []ws.WireItem{
			{Topic: "tick", Data: wireData("json/plain", []byte(`1`))},
			{Topic: "tick", Data: wireData("json/plain", []byte(`2`))},
		},
		BaseOffset:        10,
		PublisherSeqs:     map[string]int64{"aaaa000000000001": 3},
		PublisherLastSeen: map[string]float64{"aaaa000000000001": 1700000000},
	})
	// Two publishers whose IDs are not in sorted insertion order: Go writes map keys sorted.
	seqs := map[string]int64{}
	seen := map[string]float64{}
	seqs["zzzz000000000002"] = 9
	seen["zzzz000000000002"] = 1700000100
	seqs["aaaa000000000001"] = 4
	seen["aaaa000000000001"] = 1700000050
	write("state_two_publishers", ws.WorkflowStreamState{
		Log:               []ws.WireItem{},
		BaseOffset:        0,
		PublisherSeqs:     seqs,
		PublisherLastSeen: seen,
	})
	write("poll_result_binary", ws.PollResult{
		Items: []ws.WireItem{
			{Topic: "blob", Data: wireData("binary/plain", []byte{0x00, 0x01, 0xff}), Offset: 0},
		},
		NextOffset: 1,
	})
	// Zero values: nil slices and maps are written as null. Decode direction only.
	write("publish_input_zero", ws.PublishInput{})
	write("poll_input_zero", ws.PollInput{})
	write("poll_result_zero", ws.PollResult{})
	write("state_zero", ws.WorkflowStreamState{})
}
