package mysql

import (
	"fmt"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"github.com/go-mysql-org/go-mysql/server"
	"github.com/litesql/ha/internal/sqlite"
)

const (
	defaultMaxConnections = 1024
	handshakeTimeout      = 15 * time.Second
)

type Config struct {
	Port                  int
	User                  string
	Pass                  string
	MaxConnections        int
	ConnectorProvider     ConnectorProvider
	DBProvider            DBProvider
	CreateDatabaseOptions sqlite.LoadConfig
}

type Server struct {
	ConnectorProvider ConnectorProvider
	DBProvider        DBProvider
	Port              int
	User              string
	Pass              string
	MaxConnections    int

	createDatabaseOptions sqlite.LoadConfig
	listener              net.Listener
	closed                atomic.Bool
}

func NewServer(cfg Config) (*Server, error) {
	maxConns := cfg.MaxConnections
	if maxConns <= 0 {
		maxConns = defaultMaxConnections
	}
	return &Server{
		ConnectorProvider:     cfg.ConnectorProvider,
		DBProvider:            cfg.DBProvider,
		Port:                  cfg.Port,
		User:                  cfg.User,
		Pass:                  cfg.Pass,
		MaxConnections:        maxConns,
		createDatabaseOptions: cfg.CreateDatabaseOptions,
	}, nil
}

func (s *Server) ListenAndServe() error {
	l, err := net.Listen("tcp", fmt.Sprintf(":%d", s.Port))
	if err != nil {
		return err
	}
	s.listener = l

	maxConns := s.MaxConnections
	if maxConns <= 0 {
		maxConns = defaultMaxConnections
	}
	sem := make(chan struct{}, maxConns)

	go func() {
		slog.Info("MySQL server listening", "port", s.Port)
		mysqlServer := server.NewDefaultServer()
		for {
			c, err := l.Accept()
			if err != nil {
				if s.closed.Load() {
					return
				}
				slog.Error("Accept conn", "error", err)
				continue
			}

			select {
			case sem <- struct{}{}:
			default:
				slog.Warn("MySQL server max connections reached; rejecting connection", "remote", c.RemoteAddr().String())
				_ = c.Close()
				continue
			}

			go func(c net.Conn) {
				defer func() {
					<-sem
					_ = c.Close()
				}()
				if tc, ok := c.(*net.TCPConn); ok {
					_ = tc.SetKeepAlive(true)
					_ = tc.SetKeepAlivePeriod(60 * time.Second)
				}
				slog.Debug("New mysql connection", "remote", c.RemoteAddr().String())
				handler := &Handler{
					connectorProvider:     s.ConnectorProvider,
					dbProvider:            s.DBProvider,
					createDatabaseOptions: s.createDatabaseOptions,
				}
				if s.DBProvider != nil {
					handler.db, _ = s.DBProvider("")
				}
				if s.ConnectorProvider != nil {
					handler.connector, _ = s.ConnectorProvider("")
				}
				defer handler.Close()

				_ = c.SetDeadline(time.Now().Add(handshakeTimeout))
				conn, err := mysqlServer.NewConn(c, s.User, s.Pass, handler)
				_ = c.SetDeadline(time.Time{})
				if err != nil {
					slog.Error("New conn", "error", err)
					return
				}
				for {
					if err := conn.HandleCommand(); err != nil {
						if !s.closed.Load() {
							slog.Debug("HandleCommand ended", "error", err)
						}
						return
					}
				}
			}(c)
		}
	}()
	return nil
}

func (s *Server) Close() error {
	s.closed.Store(true)
	if s.listener != nil {
		return s.listener.Close()
	}
	return nil
}
