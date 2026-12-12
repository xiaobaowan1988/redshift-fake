package meta

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"time"
)

type request struct {
	Op     string `json:"op"`
	Key    string `json:"key,omitempty"`
	Value  []byte `json:"value,omitempty"`
	ModRev int64  `json:"mod_rev,omitempty"`
	Lease  int64  `json:"lease,omitempty"`
	TTLms  int64  `json:"ttl_ms,omitempty"`
}

type response struct {
	KV    *KV    `json:"kv,omitempty"`
	KVs   []KV   `json:"kvs,omitempty"`
	OK    bool   `json:"ok,omitempty"`
	Rev   int64  `json:"rev,omitempty"`
	Lease int64  `json:"lease,omitempty"`
	Error string `json:"error,omitempty"`
}

// Server serves a Store over HTTP at POST /v1/kv.
type Server struct {
	Store Store
	srv   *http.Server
	ln    net.Listener
}

// Serve starts serving on addr ("127.0.0.1:0" picks a port).
func Serve(store Store, addr string) (*Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s := &Server{Store: store, ln: ln}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/kv", s.handle)
	s.srv = &http.Server{Handler: mux}
	go s.srv.Serve(ln)
	return s, nil
}

// Addr returns the listening address.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Close stops the server.
func (s *Server) Close() error { return s.srv.Close() }

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	var req request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	var resp response
	var err error
	switch req.Op {
	case "get":
		resp.KV, err = s.Store.Get(ctx, req.Key)
	case "list":
		resp.KVs, err = s.Store.List(ctx, req.Key)
	case "put":
		resp.Rev, err = s.Store.Put(ctx, req.Key, req.Value, req.Lease)
	case "cas":
		resp.OK, resp.Rev, err = s.Store.CAS(ctx, req.Key, req.ModRev, req.Value)
	case "delete":
		err = s.Store.Delete(ctx, req.Key)
	case "grant":
		resp.Lease, err = s.Store.Grant(ctx, time.Duration(req.TTLms)*time.Millisecond)
	case "keepalive":
		err = s.Store.KeepAlive(ctx, req.Lease)
	case "revoke":
		err = s.Store.Revoke(ctx, req.Lease)
	default:
		err = fmt.Errorf("unknown op %q", req.Op)
	}
	if err != nil {
		resp.Error = err.Error()
	}
	json.NewEncoder(w).Encode(&resp)
}

// Client is a Store backed by a remote Server.
type Client struct {
	URL  string
	HTTP *http.Client
}

// Dial returns a client for the server at addr (host:port).
func Dial(addr string) *Client {
	return &Client{URL: "http://" + addr + "/v1/kv", HTTP: &http.Client{Timeout: 10 * time.Second}}
}

func (c *Client) call(ctx context.Context, req request) (*response, error) {
	b, _ := json.Marshal(req)
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	hr.Header.Set("Content-Type", "application/json")
	res, err := c.HTTP.Do(hr)
	if err != nil {
		return nil, fmt.Errorf("metastore: %w", err)
	}
	defer res.Body.Close()
	var resp response
	if err := json.NewDecoder(res.Body).Decode(&resp); err != nil {
		return nil, fmt.Errorf("metastore: %w", err)
	}
	if resp.Error != "" {
		if resp.Error == ErrLeaseNotFound.Error() {
			return nil, ErrLeaseNotFound
		}
		return nil, fmt.Errorf("metastore: %s", resp.Error)
	}
	return &resp, nil
}

func (c *Client) Get(ctx context.Context, key string) (*KV, error) {
	r, err := c.call(ctx, request{Op: "get", Key: key})
	if err != nil {
		return nil, err
	}
	return r.KV, nil
}

func (c *Client) List(ctx context.Context, prefix string) ([]KV, error) {
	r, err := c.call(ctx, request{Op: "list", Key: prefix})
	if err != nil {
		return nil, err
	}
	return r.KVs, nil
}

func (c *Client) Put(ctx context.Context, key string, v []byte, lease int64) (int64, error) {
	r, err := c.call(ctx, request{Op: "put", Key: key, Value: v, Lease: lease})
	if err != nil {
		return 0, err
	}
	return r.Rev, nil
}

func (c *Client) CAS(ctx context.Context, key string, modRev int64, v []byte) (bool, int64, error) {
	r, err := c.call(ctx, request{Op: "cas", Key: key, ModRev: modRev, Value: v})
	if err != nil {
		return false, 0, err
	}
	return r.OK, r.Rev, nil
}

func (c *Client) Delete(ctx context.Context, key string) error {
	_, err := c.call(ctx, request{Op: "delete", Key: key})
	return err
}

func (c *Client) Grant(ctx context.Context, ttl time.Duration) (int64, error) {
	r, err := c.call(ctx, request{Op: "grant", TTLms: ttl.Milliseconds()})
	if err != nil {
		return 0, err
	}
	return r.Lease, nil
}

func (c *Client) KeepAlive(ctx context.Context, lease int64) error {
	_, err := c.call(ctx, request{Op: "keepalive", Lease: lease})
	return err
}

func (c *Client) Revoke(ctx context.Context, lease int64) error {
	_, err := c.call(ctx, request{Op: "revoke", Lease: lease})
	return err
}
