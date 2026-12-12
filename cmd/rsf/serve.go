package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"

	"github.com/xiaobaowan1988/redshift-fake/internal/engine"
	"github.com/xiaobaowan1988/redshift-fake/internal/pgwire"
)

type serveFlags struct {
	auth  *string
	users *string
}

func addServeFlags(fs *flag.FlagSet) *serveFlags {
	return &serveFlags{
		auth:  fs.String("auth", "trust", "authentication: trust, password, md5 or scram-sha-256"),
		users: fs.String("users", "", "user:password list for password authentication (comma separated)"),
	}
}

// serveWire runs the PostgreSQL protocol server until interrupted.
func serveWire(e *engine.Engine, addr string, sf *serveFlags) error {
	method, err := pgwire.ParseAuthMethod(*sf.auth)
	if err != nil {
		return err
	}
	users := map[string]string{}
	for _, up := range strings.Split(*sf.users, ",") {
		if up = strings.TrimSpace(up); up == "" {
			continue
		}
		u, p, ok := strings.Cut(up, ":")
		if !ok {
			return fmt.Errorf("-users entry %q is not user:password", up)
		}
		users[u] = p
	}
	if method != pgwire.AuthTrust && len(users) == 0 {
		return fmt.Errorf("-auth %s needs -users", method)
	}
	srv := &pgwire.Server{Engine: e, Auth: method, Users: users,
		Logf: func(f string, a ...any) { fmt.Fprintf(os.Stderr, f+"\n", a...) }}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	go func() {
		<-ctx.Done()
		srv.Close()
	}()
	fmt.Fprintf(os.Stderr, "listening for PostgreSQL clients on %s (auth %s)\n", addr, method)
	return srv.ListenAndServe(addr)
}

func cmdServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	lf := addLocalFlags(fs)
	addr := fs.String("listen", "127.0.0.1:5439", "address for PostgreSQL protocol clients")
	sf := addServeFlags(fs)
	fs.Parse(args)
	l, err := lf.open()
	if err != nil {
		return err
	}
	defer l.Close()
	return serveWire(l.Engine, *addr, sf)
}
