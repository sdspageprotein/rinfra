package registrysdk

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"sync"
	"time"
)

type nodeListMessage struct {
	NodeList struct {
		Nodes []json.RawMessage `json:"nodes"`
	} `json:"NodeList"`
}

type registerAckMessage struct {
	RegisterAck struct {
		Success bool    `json:"success"`
		Error   *string `json:"error"`
	} `json:"RegisterAck"`
}

type registerMessage struct {
	Register struct {
		NodeID       string            `json:"node_id"`
		Role         string            `json:"role"`
		Endpoints    []Endpoint        `json:"endpoints"`
		Metadata     map[string]string `json:"metadata"`
		Token        string            `json:"token"`
		TraceContext any               `json:"trace_context"`
	} `json:"Register"`
}

type deregisterMessage struct {
	Deregister struct {
		NodeID       string `json:"node_id"`
		TraceContext any    `json:"trace_context"`
	} `json:"Deregister"`
}

type Client struct {
	cfg Config
	reg Registration

	mu     sync.Mutex
	state  ConnectionState
	run    *clientRun
	active *session
}

type clientRun struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

// Replies and cancellation belong to one socket. A replacement connection
// must never satisfy a request made on its predecessor.
type session struct {
	net.Conn
	done     chan struct{}
	pong     chan struct{}
	listSlot chan struct{}
	nodes    chan []json.RawMessage
}

func NewClient(cfg Config, reg Registration) (*Client, error) {
	if err := validateRegistration(reg); err != nil {
		return nil, err
	}
	cfg.fillDefaults()
	if reg.Metadata == nil {
		reg.Metadata = make(map[string]string)
	}
	if _, ok := reg.Metadata["meta.schema"]; !ok {
		reg.Metadata["meta.schema"] = "rinfra.meta.v1"
	}
	return &Client{cfg: cfg, reg: reg, state: StateDisconnected}, nil
}

func (c *Client) State() ConnectionState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

func (c *Client) Start(ctx context.Context) error {
	c.mu.Lock()
	if c.run != nil {
		c.mu.Unlock()
		return nil
	}
	lifetime, cancel := context.WithCancel(context.Background())
	run := &clientRun{ctx: lifetime, cancel: cancel, done: make(chan struct{})}
	c.run = run
	c.state = StateConnecting
	c.mu.Unlock()

	s, err := c.connectAndRegister(ctx, run)
	if err != nil {
		c.finish(run)
		return err
	}
	go c.maintain(run, s)
	return nil
}

func (c *Client) finish(run *clientRun) {
	run.cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.run = nil
	c.state = StateDisconnected
	close(run.done)
}

func (c *Client) Stop(ctx context.Context) error {
	c.mu.Lock()
	run := c.run
	if run == nil {
		c.mu.Unlock()
		return nil
	}
	var active *session
	if c.state != StateStopping {
		c.state = StateStopping
		run.cancel()
		active = c.active
	}
	c.mu.Unlock()

	wait, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if active != nil {
		// A stalled peer must not block shutdown in the best-effort write.
		stopClose := context.AfterFunc(wait, func() { active.Close() })
		_ = c.writeDeregister(active)
		stopClose()
		active.Close()
	}
	select {
	case <-run.done:
	case <-wait.Done():
	}
	return nil
}

func (c *Client) ListNodes(ctx context.Context) ([]json.RawMessage, error) {
	c.mu.Lock()
	s := c.active
	connected := c.state == StateConnected
	c.mu.Unlock()
	if !connected || s == nil {
		return nil, errors.New("registry client is not connected")
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	// V1 has no request IDs. Allow just one outstanding lookup per socket.
	select {
	case s.listSlot <- struct{}{}:
	case <-s.done:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		<-s.listSlot
		return nil, err
	}
	if err := c.writeFrame(s, "ListNodes"); err != nil {
		s.Close()
		<-s.listSlot
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	select {
	case nodes := <-s.nodes:
		<-s.listSlot
		return nodes, nil
	case <-s.done:
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, net.ErrClosed
	case <-ctx.Done():
		// Keep heartbeats running. Give a late response a bounded window
		// to arrive before letting another caller use this socket.
		go func() {
			select {
			case <-s.nodes:
			case <-s.done:
			case <-time.After(5 * time.Second):
			}
			<-s.listSlot
		}()
		return nil, ctx.Err()
	}
}

// The reader owns socket teardown. Other goroutines only close the socket to
// wake it up, including when a heartbeat and Stop happen concurrently.
func (c *Client) maintain(run *clientRun, s *session) {
	defer c.finish(run)
	for {
		go c.pingLoop(s)
		c.readLoop(s)
		s.Close()
		close(s.done)
		c.mu.Lock()
		c.active = nil
		if run.ctx.Err() != nil {
			c.mu.Unlock()
			return
		}
		c.state = StateReconnecting
		c.mu.Unlock()
		wait := c.cfg.InitialReconnect
		for {
			jitter := time.Duration(rand.Float64() * 0.2 * float64(wait))
			select {
			case <-run.ctx.Done():
				return
			case <-time.After(wait + jitter):
			}
			var err error
			s, err = c.connectAndRegister(run.ctx, run)
			if err == nil {
				break
			}
			if errors.Is(err, errRejected) || run.ctx.Err() != nil {
				return
			}
			wait = min(2*wait, c.cfg.MaxReconnect)
		}
	}
}

var errRejected = errors.New("register failed")

func (c *Client) connectAndRegister(ctx context.Context, run *clientRun) (*session, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RegisterTimeout)
	defer cancel()
	stopCancel := context.AfterFunc(run.ctx, cancel)
	defer stopCancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", c.cfg.MainAddress)
	if err != nil {
		return nil, err
	}
	stopClose := context.AfterFunc(ctx, func() { conn.Close() })
	c.mu.Lock()
	if run.ctx.Err() == nil {
		c.state = StateRegistering
	}
	c.mu.Unlock()

	err = c.writeRegister(conn)
	if err == nil {
		err = c.readRegisterAck(conn)
	}
	stopClose()
	c.mu.Lock()
	defer c.mu.Unlock()
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if run.ctx.Err() != nil {
		err = run.ctx.Err()
	}
	if err != nil {
		conn.Close()
		if run.ctx.Err() == nil {
			c.state = StateReconnecting
		}
		return nil, err
	}
	s := &session{
		Conn:     conn,
		done:     make(chan struct{}),
		pong:     make(chan struct{}, 1),
		listSlot: make(chan struct{}, 1),
		nodes:    make(chan []json.RawMessage, 1),
	}
	c.active = s
	c.state = StateConnected
	return s, nil
}

func (c *Client) readLoop(s *session) {
	for {
		payload, err := c.readFrame(s)
		if err != nil {
			return
		}
		var text string
		if json.Unmarshal(payload, &text) == nil {
			switch text {
			case "Ping":
				if c.writeFrame(s, "Pong") != nil {
					return
				}
			case "Pong":
				select {
				case s.pong <- struct{}{}:
				default:
				}
			}
			continue
		}
		var nl nodeListMessage
		if json.Unmarshal(payload, &nl) == nil && nl.NodeList.Nodes != nil {
			select {
			case s.nodes <- nl.NodeList.Nodes:
			default:
			}
		}
	}
}

func (c *Client) pingLoop(s *session) {
	ticker := time.NewTicker(c.cfg.PingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
			if c.writeFrame(s, "Ping") != nil {
				s.Close()
				return
			}
			select {
			case <-s.pong:
			case <-time.After(c.cfg.PingInterval):
				s.Close()
				return
			case <-s.done:
				return
			}
		}
	}
}

func (c *Client) writeRegister(conn net.Conn) error {
	msg := registerMessage{}
	msg.Register.NodeID = c.reg.NodeID
	msg.Register.Role = "Worker"
	msg.Register.Endpoints = c.reg.Endpoints
	msg.Register.Metadata = c.reg.Metadata
	msg.Register.Token = c.cfg.ClusterToken
	msg.Register.TraceContext = nil
	return c.writeFrame(conn, msg)
}

func (c *Client) writeDeregister(conn net.Conn) error {
	msg := deregisterMessage{}
	msg.Deregister.NodeID = c.reg.NodeID
	msg.Deregister.TraceContext = nil
	return c.writeFrame(conn, msg)
}

func (c *Client) readRegisterAck(conn net.Conn) error {
	payload, err := c.readFrame(conn)
	if err != nil {
		return err
	}
	var ack registerAckMessage
	if err := json.Unmarshal(payload, &ack); err != nil {
		return err
	}
	if ack.RegisterAck.Success {
		return nil
	}
	if ack.RegisterAck.Error != nil {
		return fmt.Errorf("%w: %s", errRejected, *ack.RegisterAck.Error)
	}
	return errRejected
}

func (c *Client) writeFrame(conn net.Conn, msg any) error {
	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(payload)))
	copy(frame[4:], payload)
	if c.cfg.RegisterTimeout > 0 {
		if err := conn.SetWriteDeadline(time.Now().Add(c.cfg.RegisterTimeout)); err != nil {
			return err
		}
	}
	_, err = conn.Write(frame)
	return err
}

func (c *Client) readFrame(conn net.Conn) ([]byte, error) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(conn, header); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(header)
	// A NodeList contains many registrations. Match the gateway's response limit.
	if size > 8*1024*1024 {
		return nil, fmt.Errorf("frame too large: %d", size)
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil, err
	}
	return payload, nil
}
