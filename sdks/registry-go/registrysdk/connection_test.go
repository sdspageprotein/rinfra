package registrysdk

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func gateway(t *testing.T) (*Client, *net.TCPListener) {
	t.Helper()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	client, err := NewClient(Config{
		MainAddress: listener.Addr().String(), RegisterTimeout: 300 * time.Millisecond,
		InitialReconnect: 50 * time.Millisecond,
	}, Registration{NodeID: "node", Endpoints: []Endpoint{{Protocol: "http", Address: "localhost:8080"}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		client.Stop(ctx)
	})
	return client, listener
}

func acceptRegister(t *testing.T, client *Client, listener *net.TCPListener) net.Conn {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	listener.SetDeadline(deadline)
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	peer.SetDeadline(deadline)
	if _, err := client.readFrame(peer); err != nil {
		t.Fatal(err)
	}
	return peer
}

func TestStartHonorsRegisterTimeout(t *testing.T) {
	client, listener := gateway(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- client.Start(ctx) }()
	acceptRegister(t, client, listener)
	select {
	case err := <-result:
		if err == nil || client.State() != StateDisconnected {
			t.Fatalf("start: %v, state: %v", err, client.State())
		}
	case <-time.After(time.Second):
		t.Fatal("still waiting for acknowledgement past RegisterTimeout")
	}
}

func TestListNodesEndsWithItsConnection(t *testing.T) {
	client, listener := gateway(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	ack := map[string]any{"RegisterAck": map[string]bool{"success": true}}
	started := make(chan error, 1)
	go func() { started <- client.Start(ctx) }()
	first := acceptRegister(t, client, listener)
	if err := client.writeFrame(first, ack); err != nil {
		t.Fatal(err)
	}
	if err := <-started; err != nil {
		t.Fatal(err)
	}

	result := make(chan error, 1)
	go func() { _, err := client.ListNodes(ctx); result <- err }()
	if _, err := client.readFrame(first); err != nil {
		t.Fatal(err)
	}
	first.Close()
	select {
	case err := <-result:
		if err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("list should fail on disconnect: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("list still waiting after disconnect")
	}
	second := acceptRegister(t, client, listener)
	if err := client.writeFrame(second, ack); err != nil {
		t.Fatal(err)
	}
	for client.State() != StateConnected && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if client.State() != StateConnected {
		t.Fatal("did not reconnect")
	}
	go func() {
		nodes, err := client.ListNodes(ctx)
		if err == nil && len(nodes) != 1 {
			err = errors.New("missing node")
		}
		result <- err
	}()
	if _, err := client.readFrame(second); err != nil {
		t.Fatal(err)
	}
	if err := client.writeFrame(second, map[string]any{"NodeList": map[string]any{"nodes": []any{map[string]string{"id": "second"}}}}); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestCancelLookupKeepsRegistrationAndDiscardsLateReply(t *testing.T) {
	client, listener := gateway(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- client.Start(ctx) }()
	peer := acceptRegister(t, client, listener)
	if err := client.writeFrame(peer, map[string]any{"RegisterAck": map[string]bool{"success": true}}); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	lookup, abort := context.WithCancel(ctx)
	go func() { _, err := client.ListNodes(lookup); result <- err }()
	if _, err := client.readFrame(peer); err != nil {
		t.Fatal(err)
	}
	abort()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("lookup failed: %v", err)
	}
	if err := client.writeFrame(peer, map[string]any{"NodeList": map[string]any{"nodes": []any{}}}); err != nil {
		t.Fatal(err)
	}
	go func() {
		nodes, err := client.ListNodes(ctx)
		if err == nil && len(nodes) != 1 {
			err = errors.New("returned stale result")
		}
		result <- err
	}()
	if _, err := client.readFrame(peer); err != nil {
		t.Fatal(err)
	}
	if err := client.writeFrame(peer, map[string]any{"NodeList": map[string]any{"nodes": []any{map[string]string{"id": "current"}}}}); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}
