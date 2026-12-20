package registrysdk

import (
	"encoding/json"
	"net"
	"strings"
	"testing"
)

func TestUnitVariantEncoding(t *testing.T) {
	payload, err := json.Marshal("Ping")
	if err != nil {
		t.Fatalf("marshal ping failed: %v", err)
	}
	if string(payload) != "\"Ping\"" {
		t.Fatalf("expected unit variant string, got %s", string(payload))
	}
}

func TestMetadataDefault(t *testing.T) {
	client, err := NewClient(
		Config{MainAddress: "127.0.0.1:7946", ClusterToken: "t"},
		Registration{
			NodeID:    "n1",
			Endpoints: []Endpoint{{Protocol: "http", Address: "10.0.1.2:8080"}},
			Metadata:  map[string]string{},
		},
	)
	if err != nil {
		t.Fatalf("new client failed: %v", err)
	}
	if got := client.reg.Metadata["meta.schema"]; got != "rinfra.meta.v1" {
		t.Fatalf("expected meta.schema default, got %q", got)
	}
}

func TestLargeNodeListFrame(t *testing.T) {
	reader, writer := net.Pipe()
	defer reader.Close()
	defer writer.Close()
	client := &Client{}
	body := strings.Repeat("x", 72*1024)
	node := map[string]any{"id": "n1", "metadata": map[string]string{"info": body}}
	msg := map[string]any{"NodeList": map[string]any{"nodes": []any{node}}}
	go func() { _ = client.writeFrame(writer, msg) }()
	frame, err := client.readFrame(reader)
	if err != nil {
		t.Fatal(err)
	}
	expected, _ := json.Marshal(msg)
	if string(frame) != string(expected) {
		t.Fatal("incomplete node list")
	}
}
