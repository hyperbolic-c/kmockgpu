package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hyperbolic-c/kmockgpu/pkg/fault"
	"github.com/hyperbolic-c/kmockgpu/pkg/state"
)

// AdminRequest is a privileged control-plane JSON command sent exclusively over /run/kmockgpu/admin/control.sock.
type AdminRequest struct {
	Command          string                         `json:"command"` // fault_inject | fault_clear | fault_events | override_set | status
	DeviceUID        string                         `json:"deviceUID,omitempty"`
	FaultType        fault.FaultType                `json:"faultType,omitempty"`
	AfterSeq         uint64                         `json:"afterSeq,omitempty"`
	Override         *state.DeviceTelemetryOverride `json:"override,omitempty"`
	ExpectedRevision uint64                         `json:"expectedRevision,omitempty"`
}

// AdminResponse returns structured results from /run/kmockgpu/admin/control.sock.
type AdminResponse struct {
	OK           bool                `json:"ok"`
	Error        string              `json:"error,omitempty"`
	Event        *fault.FaultEvent   `json:"event,omitempty"`
	Events       []fault.FaultEvent  `json:"events,omitempty"`
	ActiveFaults []fault.ActiveFault `json:"activeFaults,omitempty"`
	Board        []SurfaceStatus     `json:"board,omitempty"`
	Revision     uint64              `json:"revision,omitempty"`
	AgentEpoch   uint64              `json:"agentEpoch,omitempty"`
}

// AdminControlServer serves privileged fault/override commands strictly on <runRoot>/admin/control.sock (0600).
type AdminControlServer struct {
	agent    *NodeAgent
	sockPath string
	mu       sync.Mutex
	ln       net.Listener
	conns    map[net.Conn]struct{} // Tracked for clean timeout-bounded shutdown (P2-03)
	wg       sync.WaitGroup
}

// StartAdminControl binds <runRoot>/admin/control.sock (mode 0600 inside 0700 admin dir).
func (a *NodeAgent) StartAdminControl() (*AdminControlServer, error) {
	adminDir := filepath.Join(a.cfg.RunRoot, "admin")
	if err := os.MkdirAll(adminDir, 0o700); err != nil {
		return nil, err
	}
	sockPath := filepath.Join(adminDir, "control.sock")
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, fmt.Errorf("listen admin control sock %s: %w", sockPath, err)
	}
	if err := os.Chmod(sockPath, 0o600); err != nil {
		_ = ln.Close()
		return nil, err
	}

	s := &AdminControlServer{
		agent:    a,
		sockPath: sockPath,
		ln:       ln,
		conns:    make(map[net.Conn]struct{}),
	}
	s.wg.Add(1)
	go s.serve()
	return s, nil
}

func (s *AdminControlServer) SocketPath() string { return s.sockPath }

func (s *AdminControlServer) Close() {
	s.mu.Lock()
	if s.ln != nil {
		_ = s.ln.Close()
		s.ln = nil
	}
	for c := range s.conns {
		_ = c.Close()
		delete(s.conns, c)
	}
	s.mu.Unlock()
	s.wg.Wait()
	_ = os.Remove(s.sockPath)
}

func (s *AdminControlServer) serve() {
	defer s.wg.Done()
	for {
		s.mu.Lock()
		ln := s.ln
		s.mu.Unlock()
		if ln == nil {
			return
		}
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		s.conns[conn] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
				_ = c.Close()
			}()
			s.handleConn(c)
		}(conn)
	}
}

func (s *AdminControlServer) handleConn(c net.Conn) {
	_ = c.SetReadDeadline(time.Now().Add(30 * time.Second))
	scanner := bufio.NewScanner(c)
	enc := json.NewEncoder(c)
	for scanner.Scan() {
		_ = c.SetReadDeadline(time.Now().Add(30 * time.Second))
		var req AdminRequest
		if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
			_ = enc.Encode(AdminResponse{OK: false, Error: "invalid admin request json"})
			continue
		}
		resp := s.dispatch(context.Background(), req)
		_ = enc.Encode(resp)
	}
}

func (s *AdminControlServer) dispatch(ctx context.Context, req AdminRequest) AdminResponse {
	switch req.Command {
	case "fault_inject":
		ev, err := s.agent.InjectFault(ctx, req.DeviceUID, req.FaultType)
		if err != nil {
			return AdminResponse{OK: false, Error: err.Error()}
		}
		return AdminResponse{OK: true, Event: &ev}

	case "fault_clear":
		ev, err := s.agent.ClearFault(ctx, req.DeviceUID, req.FaultType)
		if err != nil {
			return AdminResponse{OK: false, Error: err.Error()}
		}
		return AdminResponse{OK: true, Event: &ev}

	case "fault_events":
		return AdminResponse{
			OK:           true,
			Events:       s.agent.FaultEngine().EventsSince(req.AfterSeq),
			ActiveFaults: s.agent.FaultEngine().ActiveFaults(),
		}

	case "override_set":
		if req.Override == nil {
			return AdminResponse{OK: false, Error: "override payload required"}
		}
		if _, err := s.agent.OverridesStore().Upsert(*req.Override, req.ExpectedRevision, time.Now().UTC()); err != nil {
			return AdminResponse{OK: false, Error: err.Error()}
		}
		if err := s.agent.Publish(ctx); err != nil {
			return AdminResponse{OK: false, Error: err.Error()}
		}
		return AdminResponse{OK: true, Revision: s.agent.CurrentView().Revision}

	case "status":
		v := s.agent.CurrentView()
		return AdminResponse{
			OK:           true,
			Revision:     v.Revision,
			AgentEpoch:   v.AgentEpoch,
			Board:        s.agent.Reconciler().Board(),
			ActiveFaults: s.agent.FaultEngine().ActiveFaults(),
		}

	default:
		return AdminResponse{OK: false, Error: fmt.Sprintf("unknown admin command %q", req.Command)}
	}
}

// SendAdminCommand sends a single AdminRequest to control.sock and decodes the AdminResponse.
func SendAdminCommand(sockPath string, req AdminRequest, timeout time.Duration) (*AdminResponse, error) {
	conn, err := net.DialTimeout("unix", sockPath, timeout)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(timeout))

	raw, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write(append(raw, '\n')); err != nil {
		return nil, err
	}
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	var resp AdminResponse
	if err := json.Unmarshal(line, &resp); err != nil {
		return nil, err
	}
	if !resp.OK {
		return &resp, errors.New(resp.Error)
	}
	return &resp, nil
}
