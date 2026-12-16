package ha

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	haconnect "github.com/litesql/go-ha/connect"
)

type Connector struct {
	mu                      *sync.Mutex
	stateMu                 sync.RWMutex
	driver                  driver.Driver
	connHooksProvider       ConnHooksProvider
	backupFn                BackupFn
	dsn                     string
	connectorKey            string
	name                    string
	extensions              []string
	embeddedNatsConfig      *EmbeddedNatsConfig
	replicas                int
	streamMaxAge            time.Duration
	metadataRetention       time.Duration
	replicationURL          string
	natsOptions             []nats.Option
	replicationStream       string
	deliverPolicy           string
	publisherTimeout        time.Duration
	asyncPublisher          bool
	outboxBatchSize         int
	snapshotInterval        time.Duration
	disableDDLSync          bool
	replicationID           string
	rowIdentify             RowIdentify
	autoStart               bool
	forcePublishBeforeStart bool
	clusterSize             int
	waitFor                 chan struct{}
	natsConn                *nats.Conn
	ownsNatsConn            bool
	replicationSubject      string
	started                 atomic.Bool
	otelEnabled             bool
	otelMeterProvider       metric.MeterProvider
	otelTracerProvider      trace.TracerProvider
	telemetry               *openTelemetry

	publisher   Publisher
	subscriber  Subscriber
	interceptor ChangeSetInterceptor
	snapshotter DBSnapshotter

	cdcPublisher CDCPublisher

	leaderElectionLocalTarget string
	leaderProvider            LeaderProvider
	leaderCancel              context.CancelFunc

	db          *sql.DB
	queryRouter *regexp.Regexp

	grpcPort     int
	grpcTimeout  time.Duration
	grpcToken    string
	grpcInsecure bool

	proxiedDB               *sql.DB
	proxiedPositionProvider ProxiedPositionProvider

	obsMu          sync.Mutex
	obsLagCache    map[string]uint64
	obsLagCachedAt time.Time
	obsLagErr      string

	noHooksConnector driver.Connector

	multiwriterMu      sync.Mutex
	multiwriterChecked atomic.Bool
	multiwriterCached  atomic.Bool

	closeCh   chan struct{}
	closeOnce sync.Once
	closers   []io.Closer
}

func NewConnector(dsn string, drv driver.Driver, connHooksFactory ConnHooksFactory, backupFn BackupFn, options ...Option) (*Connector, error) {
	connKey := normalizeConnectorKey(dsn)

	muConnectors.Lock()
	if existing, ok := connectors[connKey]; ok {
		muConnectors.Unlock()
		return existing, nil
	}
	if existing, ok := connectors[dsn]; ok {
		muConnectors.Unlock()
		return existing, nil
	}
	defer muConnectors.Unlock()

	c := Connector{
		mu:                &sync.Mutex{},
		clusterSize:       1,
		dsn:               dsn,
		connectorKey:      connKey,
		driver:            drv,
		backupFn:          backupFn,
		rowIdentify:       PK,
		replicationStream: DefaultStream,
		publisherTimeout:  15 * time.Second,
		grpcTimeout:       5 * time.Second,
		replicas:          1,
		leaderProvider:    &StaticLeader{},
		autoStart:         true,
		outboxBatchSize:   100,
		closeCh:           make(chan struct{}),
		natsOptions: []nats.Option{
			nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
				if err != nil {
					slog.Error("NATS got disconnected!", "reason", err)
				}
			}),
			nats.ReconnectHandler(func(nc *nats.Conn) {
				slog.Info("NATS got reconnected!", "url", nc.ConnectedUrl())
			}),
			nats.ClosedHandler(func(nc *nats.Conn) {
				if err := nc.LastError(); err != nil {
					slog.Error("NATS connection closed.", "reason", err)
				}
			}),
			nats.MaxReconnects(-1),
		},
	}
	if dsnHasMultiwriter(dsn) || dsnHasMultiwriter(connKey) {
		c.multiwriterCached.Store(true)
		c.multiwriterChecked.Store(true)
	}
	var cleanupOnFail []func()
	connectorCreated := false
	defer func() {
		if !connectorCreated {
			if err := c.telemetry.close(); err != nil {
				slog.Error("failed to unregister OpenTelemetry metrics", "error", err)
			}
			for i := len(cleanupOnFail) - 1; i >= 0; i-- {
				cleanupOnFail[i]()
			}
			for i := len(c.closers) - 1; i >= 0; i-- {
				_ = c.closers[i].Close()
			}
		}
	}()
	for _, opt := range options {
		opt(&c)
	}
	c.applyEffectiveMetadataRetention()
	if c.name == "" {
		hostname, err := os.Hostname()
		if err != nil {
			return nil, fmt.Errorf("failed to get hostname, define a replication name using ha.WithName(\"node_name\") option: %w", err)
		}
		c.name = hostname
	}
	var (
		err      error
		natsConn *nats.Conn
	)
	if c.embeddedNatsConfig != nil {
		var (
			ncs *natsClientServer
			ok  bool
		)
		if ncs, ok = natsClientServers[c.embeddedNatsConfig]; !ok {
			ncs, err = runEmbeddedNATSServer(*c.embeddedNatsConfig, c.natsOptions...)
			if err != nil {
				return nil, fmt.Errorf("failed to start embedded NATS server: %w", err)
			}
			natsClientServers[c.embeddedNatsConfig] = ncs
			natsConn = ncs.client
		} else {
			ncs.count++
			natsClientServers[c.embeddedNatsConfig] = ncs
			natsConn = ncs.client
		}
		cleanupOnFail = append(cleanupOnFail, func() {
			if cur, exists := natsClientServers[c.embeddedNatsConfig]; exists {
				cur.count--
				natsClientServers[c.embeddedNatsConfig] = cur
				if cur.count <= 0 {
					if !cur.client.IsClosed() {
						cur.client.Close()
					}
					delete(natsClientServers, c.embeddedNatsConfig)
					if cur.server.Running() {
						go cur.server.Shutdown()
						cur.server.WaitForShutdown()
					}
				}
			}
		})
	}

	if c.replicationURL != "" {
		natsConn, err = nats.Connect(c.replicationURL, c.natsOptions...)
		if err != nil {
			return nil, fmt.Errorf("failed to connect to NATS server at %q: %w", c.replicationURL, err)
		}
		c.ownsNatsConn = true
		cleanupOnFail = append(cleanupOnFail, func() {
			natsConn.Close()
		})
	}

	if c.replicationID == "" {
		c.replicationID = filenameFromDSN(dsn)
		if c.replicationID != "" {
			c.replicationID = filepath.Base(c.replicationID)
		}
	}
	subject := c.replicationStream
	if c.replicationID != "" {
		subject = fmt.Sprintf("%s.%s", c.replicationStream, normalizeNatsIdentifier(c.replicationID))
	}
	c.natsConn = natsConn
	c.replicationSubject = subject

	if c.leaderElectionLocalTarget != "" {
		if natsConn == nil {
			return nil, fmt.Errorf("no NATS connection available to start leader election")
		}
		leaderCtx, leaderCancel := context.WithCancel(context.Background())
		c.leaderCancel = leaderCancel
		cleanupOnFail = append(cleanupOnFail, leaderCancel)
		leaderProvider, err := StartLeaderElection(leaderCtx,
			c.leaderElectionLocalTarget, natsConn, subject, c.clusterSize, c.replicas, filepath.Join(os.TempDir(), fmt.Sprintf("ha-election-%s.log", c.name)))
		if err != nil {
			return nil, fmt.Errorf("failed to start leader election: %w", err)
		}
		c.leaderProvider = leaderProvider
	}

	// Initialize connection hooks provider before constructing subscribers so
	// both DBSubscriber and NATSSubscriber receive a non-nil ConnProvider.
	c.connHooksProvider = connHooksFactory()
	c.noHooksConnector, err = c.connHooksProvider.NoHooksConnector(dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to create no-hooks connector: %w", err)
	}

	if natsConn != nil && c.publisher == nil {
		streamConfig := jetstream.StreamConfig{
			Name:      c.replicationStream,
			Replicas:  c.replicas,
			Subjects:  []string{c.replicationStream, fmt.Sprintf("%s.>", c.replicationStream)},
			Storage:   jetstream.FileStorage,
			MaxAge:    c.streamMaxAge,
			Discard:   jetstream.DiscardOld,
			Retention: jetstream.LimitsPolicy,
		}
		c.publisher, err = NewNATSPublisher(natsConn, subject, c.publisherTimeout, &streamConfig)
		if err != nil {
			return nil, fmt.Errorf("failed to start NATS publisher: %w", err)
		}
	}
	if pubCloser, ok := c.publisher.(io.Closer); ok {
		c.closers = append(c.closers, pubCloser)
	}

	var (
		localDBPub *DBPublisher
		localDBSub *DBSubscriber
	)
	if c.streamMaxAge > 0 && c.publisher == nil && c.subscriber == nil {
		localDBPub, err = NewDBPublisher(nil, c.streamMaxAge)
		if err != nil {
			return nil, fmt.Errorf("failed to start DB publisher: %w", err)
		}
		c.closers = append(c.closers, localDBPub)

		c.publisher = localDBPub

		localDBSub, err = NewDBSubscriber(DBSubscriberConfig{
			ConnProvider: c.connHooksProvider,
			Interceptor:  c.interceptor,
			RowIdentify:  c.rowIdentify,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to start DB subscriber: %w", err)
		}
		localDBPub.sharedSub = localDBSub
		c.subscriber = localDBSub
	}

	if localDBPub != nil && localDBSub != nil {
		tempDB := sql.OpenDB(&c)
		defer tempDB.Close()
		var filename string
		err := tempDB.QueryRow("SELECT file FROM pragma_database_list WHERE name = 'main'").Scan(&filename)
		if err != nil {
			return nil, fmt.Errorf("failed to get database filename: %w", err)
		}

		connector, err := c.connHooksProvider.NoHooksConnector("file:" + filepath.Join(filepath.Dir(filename), strings.TrimSuffix(c.replicationID, ".db")+"_history.db"))
		if err != nil {
			return nil, fmt.Errorf("failed to create no-hooks connector: %w", err)
		}
		historyDB := sql.OpenDB(connector)
		c.closers = append(c.closers, historyDB)

		_, err = historyDB.Exec(`PRAGMA journal_mode=WAL; 
			CREATE TABLE IF NOT EXISTS ha_changesets(
				seq INTEGER PRIMARY KEY AUTOINCREMENT, 
				changeset JSONB,
				timestamp INTEGER GENERATED ALWAYS AS (jsonb_extract(changeset, '$.timestamp_ns')) VIRTUAL
			);
			CREATE INDEX IF NOT EXISTS idx_timestamp 
				ON ha_changesets(timestamp);`)
		if err != nil {
			return nil, fmt.Errorf("create changesets table: %w", err)
		}
		localDBPub.db = historyDB
		localDBSub.historyDB = historyDB
	}
	if natsConn != nil {
		if c.subscriber == nil {
			durable := normalizeNatsIdentifier(fmt.Sprintf("%s_%s", c.replicationID, c.name))
			natsSub, err := NewNATSSubscriber(NATSSubscriberConfig{
				Node:         c.name,
				Durable:      durable,
				NatsConn:     natsConn,
				Stream:       c.replicationStream,
				Subject:      subject,
				Policy:       c.deliverPolicy,
				ConnProvider: c.connHooksProvider,
				Interceptor:  c.interceptor,
				RowIdentify:  c.rowIdentify,
			})
			if err != nil {
				return nil, fmt.Errorf("failed to create NATS subscriber: %w", err)
			}
			c.subscriber = natsSub
			c.closers = append(c.closers, natsSub)
		}
		if c.snapshotter == nil {
			natsSnap, err := NewNATSSnapshotter(context.Background(), natsConn, c.replicas, c.replicationStream, c.db, c.backupFn, c.snapshotInterval, c.subscriber, c.replicationID)
			if err != nil {
				return nil, fmt.Errorf("failed to create NATS snapshotter: %w", err)
			}
			c.snapshotter = natsSnap
			c.closers = append(c.closers, natsSnap)
		}
	}
	if c.publisher == nil {
		c.publisher = NewNoopPublisher()
	} else if c.asyncPublisher {
		asyncPublisher := NewOutboxPublisher(c.publisher, subject, c.outboxBatchSize)
		c.publisher = asyncPublisher
		c.closers = append(c.closers, asyncPublisher)
	}
	if c.subscriber == nil {
		c.subscriber = NewNoopSubscriber()
	}
	if c.otelEnabled {
		c.telemetry, err = newOpenTelemetry(&c)
		if err != nil {
			return nil, err
		}
		if subscriber, ok := c.subscriber.(*NATSSubscriber); ok {
			subscriber.telemetry = c.telemetry
		}
		if snapshotter, ok := c.snapshotter.(*NATSSnapshotter); ok {
			snapshotter.telemetry = c.telemetry
			snapshotter.nodeName = c.name
			snapshotter.replicationID = c.replicationID
		}
		c.publisher = wrapTelemetryPublisher(c.publisher, c.telemetry, c.name, c.replicationID)
	}

	if c.grpcPort > 0 {
		if _, ok := grpcServers[c.grpcPort]; !ok {
			lis, err := net.Listen("tcp", fmt.Sprintf(":%d", c.grpcPort))
			if err != nil {
				return nil, fmt.Errorf("failed to start gRPC server: %w", err)
			}
			var interceptors []connect.ServerInterceptor
			if c.grpcToken == "" {
				slog.Warn("no gRPC token configured, the gRPC server will be unauthenticated. Do not use this configuration in production environments!")
			} else {
				authInterceptor := haconnect.NewAuthInterceptor(c.grpcToken)
				interceptors = append(interceptors, authInterceptor)
			}
			mux := http.NewServeMux()
			MountConnect(mux, interceptors)
			p := new(http.Protocols)
			p.SetHTTP1(true)
			p.SetUnencryptedHTTP2(true)
			s := http.Server{
				Handler:   mux,
				Protocols: p,
			}
			slog.Info("HA gRPC/connect server listening", "addr", lis.Addr())
			go func() {
				if err := s.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
					log.Fatalf("failed to serve grpc: %v", err)
				}
			}()
			grpcServers[c.grpcPort] = &haconnect.Server{
				Server:         &s,
				ReferenceCount: 1,
			}
		} else {
			grpcServers[c.grpcPort].ReferenceCount++
		}
		cleanupOnFail = append(cleanupOnFail, func() {
			if srv, exists := grpcServers[c.grpcPort]; exists {
				srv.ReferenceCount--
				if srv.ReferenceCount <= 0 {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_ = srv.Shutdown(ctx)
					delete(grpcServers, c.grpcPort)
				}
			}
		})
	}

	if c.autoStart {
		if c.waitFor == nil {
			c.db = sql.OpenDB(&c)
			c.closers = append(c.closers, c.db)
			if c.subscriber.DB() == nil {
				c.subscriber.SetDB(c.db)
			}
			err = c.subscriber.Start()
			if err != nil {
				return nil, fmt.Errorf("failed to start subscriber: %w", err)
			}
			c.started.Store(true)
			c.startMetadataCompactor()
			if c.snapshotter != nil {
				if c.snapshotter.DB() == nil {
					c.snapshotter.SetDB(c.db)
				}
				c.snapshotter.Start()
			}
			if binder, ok := c.publisher.(interface{ BindLocalDB(*sql.DB) error }); ok {
				localDB := sql.OpenDB(c.noHooksConnector)
				if err := binder.BindLocalDB(localDB); err != nil {
					localDB.Close()
					return nil, fmt.Errorf("bind two-phase commit local database: %w", err)
				}
				c.closers = slices.Insert(c.closers, 0, io.Closer(localDB))
			}
		} else {
			if !c.forcePublishBeforeStart {
				c.publisher = &delayedStartPublisher{
					pub: c.publisher,
				}
			}
			go func() {
				select {
				case <-c.waitFor:
				case <-c.closeCh:
					return
				}
				c.stateMu.Lock()
				select {
				case <-c.closeCh:
					c.stateMu.Unlock()
					return
				default:
				}
				db := sql.OpenDB(&c)
				c.db = db
				c.closers = append(c.closers, db)
				if delayedStartPub, ok := c.publisher.(*delayedStartPublisher); ok {
					c.publisher = delayedStartPub.pub
				}
				pub := c.publisher
				c.stateMu.Unlock()

				if c.subscriber.DB() == nil {
					c.subscriber.SetDB(db)
				}
				err := c.subscriber.Start()
				if err != nil {
					slog.Error("failed to start subscriber", "error", err)
				} else {
					c.started.Store(true)
					c.startMetadataCompactor()
				}
				if c.snapshotter != nil {
					if c.snapshotter.DB() == nil {
						c.snapshotter.SetDB(db)
					}
					c.snapshotter.Start()
				}
				if binder, ok := pub.(interface{ BindLocalDB(*sql.DB) error }); ok {
					localDB := sql.OpenDB(c.noHooksConnector)
					if err := binder.BindLocalDB(localDB); err != nil {
						localDB.Close()
						slog.Error("bind two-phase commit local database failed", "error", err)
						return
					}
					c.stateMu.Lock()
					select {
					case <-c.closeCh:
						c.stateMu.Unlock()
						_ = localDB.Close()
						return
					default:
						c.closers = slices.Insert(c.closers, 0, io.Closer(localDB))
					}
					c.stateMu.Unlock()
				}
			}()
		}
	} else {
		if !c.forcePublishBeforeStart {
			c.publisher = &delayedStartPublisher{
				pub: c.publisher,
			}
		}
		c.db = sql.OpenDB(&c)
		c.closers = append(c.closers, c.db)

		if c.subscriber.DB() == nil {
			c.subscriber.SetDB(c.db)
		}
		if c.snapshotter != nil && c.snapshotter.DB() == nil {
			c.snapshotter.SetDB(c.db)
		}
	}

	slog.Debug("go-ha connector created", "dsn", dsn, "replication_id", c.replicationID, "node_name", c.name, "pub", fmt.Sprintf("%T", c.publisher), "sub", fmt.Sprintf("%T", c.subscriber), "snapshotter", fmt.Sprintf("%T", c.snapshotter), "proxiedDB", c.proxiedDB != nil, "telemetry", c.otelEnabled)

	connectors[connKey] = &c
	connectorCreated = true
	return &c, nil
}

func (c *Connector) SetProxiedDB(db *sql.DB) {
	c.stateMu.Lock()
	c.proxiedDB = db
	c.stateMu.Unlock()
}

func (c *Connector) ProxiedDB() *sql.DB {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.proxiedDB
}

func (c *Connector) SetProxiedPositionProvider(provider ProxiedPositionProvider) {
	c.stateMu.Lock()
	c.proxiedPositionProvider = provider
	c.stateMu.Unlock()
}

func (c *Connector) ProxiedPositionProvider() ProxiedPositionProvider {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.proxiedPositionProvider
}

func (c *Connector) Start(db *sql.DB) error {
	c.stateMu.Lock()
	if db != nil {
		c.db = db
	}
	if c.autoStart {
		c.stateMu.Unlock()
		return nil
	}
	if delayedStartPub, ok := c.publisher.(*delayedStartPublisher); ok {
		c.publisher = delayedStartPub.pub
	}
	pub := c.publisher
	c.stateMu.Unlock()

	if binder, ok := pub.(interface{ BindLocalDB(*sql.DB) error }); ok {
		localDB := sql.OpenDB(c.noHooksConnector)
		if err := binder.BindLocalDB(localDB); err != nil {
			localDB.Close()
			return fmt.Errorf("bind two-phase commit local database: %w", err)
		}
		c.stateMu.Lock()
		c.closers = slices.Insert(c.closers, 0, io.Closer(localDB))
		c.stateMu.Unlock()
	}
	if db != nil {
		c.subscriber.SetDB(db)
	}
	err := c.subscriber.Start()
	if err != nil {
		return err
	}
	c.started.Store(true)
	c.startMetadataCompactor()

	if c.snapshotter != nil {
		if db != nil {
			c.snapshotter.SetDB(db)
		}
		c.snapshotter.Start()
	}
	return nil
}

func (c *Connector) Backup(ctx context.Context, writer io.Writer) error {
	if c.backupFn == nil {
		return fmt.Errorf("backup function not configured")
	}
	return c.backupFn(ctx, c.DB(), writer)
}

func (c *Connector) NodeName() string {
	return c.name
}

func (c *Connector) ReplicationID() string {
	return c.replicationID
}

func (c *Connector) GrpcTimeout() time.Duration {
	return c.grpcTimeout
}

func (c *Connector) GrpcToken() string {
	return c.grpcToken
}

func (c *Connector) GrpcInsecure() bool {
	return c.grpcInsecure
}

func (c *Connector) DisableDDLSync() bool {
	return c.disableDDLSync
}

func (c *Connector) QueryRouter() *regexp.Regexp {
	return c.queryRouter
}

func (c *Connector) Publisher() Publisher {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.publisher
}

func (c *Connector) CDCPublisher() CDCPublisher {
	return c.cdcPublisher
}

func (c *Connector) Subscriber() Subscriber {
	return c.subscriber
}

func (c *Connector) Snapshotter() DBSnapshotter {
	return c.snapshotter
}

func (c *Connector) DB() *sql.DB {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.db
}

func (c *Connector) DeliveredInfo(ctx context.Context, name string) (any, error) {
	return c.subscriber.DeliveredInfo(ctx, name)
}

func (c *Connector) RemoveConsumer(ctx context.Context, name string) error {
	return c.subscriber.RemoveConsumer(ctx, name)
}

func (c *Connector) TakeSnapshot(ctx context.Context) (sequence uint64, err error) {
	if c.snapshotter == nil {
		return 0, ErrSnapshotterNotConfigured
	}
	if c.telemetry == nil {
		return c.snapshotter.TakeSnapshot(ctx)
	}
	if _, ok := c.snapshotter.(*NATSSnapshotter); ok {
		return c.snapshotter.TakeSnapshot(ctx)
	}
	ctx, span := c.telemetry.tracer.Start(ctx, "go_ha.snapshot.create")
	defer span.End()
	started := time.Now()
	sequence, err = c.snapshotter.TakeSnapshot(ctx)
	c.telemetry.recordSnapshot(ctx, started, sequence, err, c.name, c.replicationID)
	span.SetAttributes(attribute.Int64("snapshot.sequence", sequenceToInt64(sequence)))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return sequence, err
}

func (c *Connector) LatestSnapshot(ctx context.Context) (uint64, io.ReadCloser, error) {
	if c.snapshotter == nil {
		return 0, nil, ErrSnapshotterNotConfigured
	}
	return c.snapshotter.LatestSnapshot(ctx)
}

func (c *Connector) PubSeq() uint64 {
	pub := c.Publisher()
	if pub == nil {
		return 0
	}
	return pub.Sequence()
}

func (c *Connector) LatestSeq() uint64 {
	if c.subscriber == nil {
		return 0
	}
	return c.subscriber.LatestSeq()
}

func (c *Connector) ContiguousSeq() uint64 {
	latest := c.LatestSeq()
	pub := c.Publisher()
	if pub == nil {
		return latest
	}
	var start, end uint64
	if rp, ok := pub.(interface{ SequenceRange() (uint64, uint64) }); ok {
		start, end = rp.SequenceRange()
	} else {
		end = pub.Sequence()
		start = end
	}
	if end > latest && start <= latest+1 {
		return end
	}
	return latest
}

func (c *Connector) LeaderProvider() LeaderProvider {
	return c.leaderProvider
}

func (c *Connector) HistoryBySeq(ctx context.Context, startSeq uint64) ([]haconnect.HistoryItem, error) {
	return c.subscriber.HistoryBySeq(ctx, startSeq)
}

func (c *Connector) HistoryByTime(ctx context.Context, duration time.Duration) ([]haconnect.HistoryItem, error) {
	return c.subscriber.HistoryByTime(ctx, duration)
}

func (c *Connector) UndoBySeq(ctx context.Context, startSeq uint64, filterType haconnect.UndoFilter, filterEntities map[string][]int64) error {
	return c.subscriber.UndoBySeq(ctx, startSeq, filterType, filterEntities)
}

func (c *Connector) UndoByTime(ctx context.Context, duration time.Duration, filterType haconnect.UndoFilter, filterEntities map[string][]int64) error {
	return c.subscriber.UndoByTime(ctx, duration, filterType, filterEntities)
}

func (c *Connector) effectiveMetadataRetention() time.Duration {
	if c.metadataRetention > 0 {
		return c.metadataRetention
	}
	if c.streamMaxAge > 0 {
		return c.streamMaxAge
	}
	return 0
}

func applyLWWRetentionRecursive(interceptor ChangeSetInterceptor, ttl time.Duration) {
	if interceptor == nil || ttl <= 0 {
		return
	}
	switch v := interceptor.(type) {
	case *LastWriterWinsInterceptor:
		if v.retentionTTL <= 0 {
			v.retentionTTL = ttl
		}
	case *CompositeInterceptor:
		for _, sub := range v.interceptors {
			applyLWWRetentionRecursive(sub, ttl)
		}
	}
}

func collectLWWInterceptors(interceptor ChangeSetInterceptor, out *[]*LastWriterWinsInterceptor) {
	switch v := interceptor.(type) {
	case *LastWriterWinsInterceptor:
		*out = append(*out, v)
	case *CompositeInterceptor:
		for _, sub := range v.interceptors {
			collectLWWInterceptors(sub, out)
		}
	}
}

func (c *Connector) applyEffectiveMetadataRetention() {
	if ttl := c.effectiveMetadataRetention(); ttl > 0 {
		applyLWWRetentionRecursive(c.interceptor, ttl)
	}
}

// PruneMetadata compacts internal HA metadata tables (LWW version/tombstone records
// and COMMITTED two-phase commit transaction records) older than olderThan.
func (c *Connector) PruneMetadata(ctx context.Context, olderThan time.Duration) error {
	if olderThan <= 0 {
		return nil
	}
	db := c.DB()
	if db == nil {
		return nil
	}
	cutoff := time.Now().Add(-olderThan)
	localCtx := ContextLocalDB(ctx, true)

	var errs error
	var lwwList []*LastWriterWinsInterceptor
	collectLWWInterceptors(c.interceptor, &lwwList)
	for _, lww := range lwwList {
		if _, err := lww.PruneBefore(localCtx, db, cutoff); err != nil {
			errs = errors.Join(errs, err)
		}
	}
	if _, err := haconnect.PruneTwoPhaseTransactions(localCtx, db, cutoff); err != nil {
		errs = errors.Join(errs, err)
	}
	return errs
}

func (c *Connector) startMetadataCompactor() {
	ttl := c.effectiveMetadataRetention()
	if ttl <= 0 {
		return
	}
	interval := ttl / 2
	if interval < 10*time.Second {
		interval = 10 * time.Second
	}
	if interval > 10*time.Minute {
		interval = 10 * time.Minute
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-c.closeCh:
				return
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				if err := c.PruneMetadata(ctx, ttl); err != nil {
					slog.Debug("metadata compaction encountered an error", "error", err)
				}
				cancel()
			}
		}
	}()
}

func (c *Connector) Close() {
	c.closeOnce.Do(func() {
		if c.closeCh != nil {
			close(c.closeCh)
		}
		if c.leaderCancel != nil {
			c.leaderCancel()
		}
		if err := c.telemetry.close(); err != nil {
			slog.Error("failed to unregister OpenTelemetry metrics", "error", err)
		}

		c.stateMu.Lock()
		closers := slices.Clone(c.closers)
		c.closers = nil
		c.stateMu.Unlock()

		// Close in reverse initialization order so subscribers/snapshotters/outbox stop before DB closes.
		for i := len(closers) - 1; i >= 0; i-- {
			_ = closers[i].Close()
		}

		if c.ownsNatsConn && c.natsConn != nil && !c.natsConn.IsClosed() {
			c.natsConn.Close()
		}

		muConnectors.Lock()
		defer muConnectors.Unlock()

		delete(connectors, c.dsn)
		if c.connectorKey != "" {
			delete(connectors, c.connectorKey)
		}

		if c.embeddedNatsConfig != nil {
			ncs, ok := natsClientServers[c.embeddedNatsConfig]
			if ok {
				ncs.count--
				natsClientServers[c.embeddedNatsConfig] = ncs
				if ncs.count <= 0 {
					if !ncs.client.IsClosed() {
						ncs.client.Close()
					}
					delete(natsClientServers, c.embeddedNatsConfig)
					if ncs.server.Running() {
						go ncs.server.Shutdown()
						ncs.server.WaitForShutdown()
					}
				}
			}
		}

		if c.grpcPort > 0 {
			if server, ok := grpcServers[c.grpcPort]; ok {
				server.ReferenceCount--
				if server.ReferenceCount <= 0 {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_ = server.Shutdown(ctx)
					delete(grpcServers, c.grpcPort)
				}
			}
		}
	})
}

func (c *Connector) Driver() driver.Driver {
	return c.driver
}

func (c *Connector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.driver.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	if !c.multiwriterChecked.Load() {
		c.detectMultiwriterOnConn(ctx, conn)
	}
	return c.connHooksProvider.RegisterHooks(conn, c)
}

func (c *Connector) IsMultiwriter() bool {
	if c == nil {
		return false
	}
	if c.multiwriterChecked.Load() {
		return c.multiwriterCached.Load()
	}
	c.multiwriterMu.Lock()
	defer c.multiwriterMu.Unlock()
	if c.multiwriterChecked.Load() {
		return c.multiwriterCached.Load()
	}
	if dsnHasMultiwriter(c.dsn) || dsnHasMultiwriter(c.connectorKey) {
		c.multiwriterCached.Store(true)
		c.multiwriterChecked.Store(true)
		return true
	}
	var rawConn driver.Conn
	if c.noHooksConnector != nil {
		if conn, err := c.noHooksConnector.Connect(context.Background()); err == nil && conn != nil {
			rawConn = conn
		}
	}
	if rawConn == nil && c.driver != nil {
		if conn, err := c.driver.Open(c.dsn); err == nil && conn != nil {
			rawConn = conn
		}
	}
	if rawConn != nil {
		isMW := probeHCTreeDriverConn(context.Background(), rawConn)
		_ = rawConn.Close()
		c.multiwriterCached.Store(isMW)
		c.multiwriterChecked.Store(true)
		return isMW
	}
	if db := c.DB(); db != nil {
		isMW := probeHCTreeSQLDB(context.Background(), db)
		c.multiwriterCached.Store(isMW)
		c.multiwriterChecked.Store(true)
		return isMW
	}
	return false
}

func (c *Connector) detectMultiwriterOnConn(ctx context.Context, conn driver.Conn) {
	if c == nil || c.multiwriterChecked.Load() {
		return
	}
	c.multiwriterMu.Lock()
	defer c.multiwriterMu.Unlock()
	if c.multiwriterChecked.Load() {
		return
	}
	if dsnHasMultiwriter(c.dsn) || dsnHasMultiwriter(c.connectorKey) {
		c.multiwriterCached.Store(true)
		c.multiwriterChecked.Store(true)
		return
	}
	if conn == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	isMW := probeHCTreeDriverConn(ctx, conn)
	c.multiwriterCached.Store(isMW)
	c.multiwriterChecked.Store(true)
}

func dsnHasMultiwriter(dsn string) bool {
	_, rawQuery, ok := strings.Cut(dsn, "?")
	if !ok || rawQuery == "" {
		return false
	}
	for part := range strings.SplitSeq(rawQuery, "&") {
		if part == "" {
			continue
		}
		k, v, hasVal := strings.Cut(part, "=")
		if !hasVal {
			continue
		}
		if uk, err := url.QueryUnescape(k); err == nil {
			k = uk
		}
		if uv, err := url.QueryUnescape(v); err == nil {
			v = uv
		}
		lk := strings.ToLower(strings.TrimSpace(k))
		lv := strings.ToLower(strings.TrimSpace(v))
		switch lk {
		case "vfs":
			if lv == "multiwriter" {
				return true
			}
		case "hctree":
			if lv == "1" || lv == "true" || lv == "t" || lv == "on" || lv == "yes" {
				return true
			}
		}
	}
	return false
}

func probeHCTreeDriverConn(ctx context.Context, conn driver.Conn) bool {
	if val, hasRow, err := queryDriverSingleValue(ctx, conn, "PRAGMA main.hct_ndbfile"); err == nil && hasRow && isNonEmptyHCTNdbfile(val) {
		return true
	}
	if val, hasRow, err := queryDriverSingleValue(ctx, conn, "PRAGMA main.hct_try_before_unevict"); err == nil && hasRow && isPresentPragmaValue(val) {
		return true
	}
	return false
}

func probeHCTreeSQLDB(ctx context.Context, db *sql.DB) bool {
	localCtx := ContextLocalDB(ctx, true)
	if val, hasRow, err := querySQLDBSingleValue(localCtx, db, "PRAGMA main.hct_ndbfile"); err == nil && hasRow && isNonEmptyHCTNdbfile(val) {
		return true
	}
	if val, hasRow, err := querySQLDBSingleValue(localCtx, db, "PRAGMA main.hct_try_before_unevict"); err == nil && hasRow && isPresentPragmaValue(val) {
		return true
	}
	return false
}

func isNonEmptyHCTNdbfile(val any) bool {
	switch v := val.(type) {
	case nil:
		return false
	case int64:
		return v > 0
	case int:
		return v > 0
	case string:
		s := strings.TrimSpace(v)
		return s != "" && s != "0"
	case []byte:
		s := strings.TrimSpace(string(v))
		return s != "" && s != "0"
	default:
		s := strings.TrimSpace(fmt.Sprint(v))
		return s != "" && s != "0"
	}
}

func isPresentPragmaValue(val any) bool {
	switch v := val.(type) {
	case nil:
		return false
	case string:
		return strings.TrimSpace(v) != ""
	case []byte:
		return strings.TrimSpace(string(v)) != ""
	default:
		return true
	}
}

func queryDriverSingleValue(ctx context.Context, conn driver.Conn, query string) (driver.Value, bool, error) {
	var (
		rows driver.Rows
		stmt driver.Stmt
		err  error
	)
	if q, ok := conn.(driver.QueryerContext); ok {
		rows, err = q.QueryContext(ctx, query, nil)
		if errors.Is(err, driver.ErrSkip) {
			rows = nil
			err = nil
		} else if err != nil {
			return nil, false, err
		}
	}
	if rows == nil {
		if p, ok := conn.(driver.ConnPrepareContext); ok {
			stmt, err = p.PrepareContext(ctx, query)
		} else {
			stmt, err = conn.Prepare(query)
		}
		if err != nil {
			return nil, false, err
		}
		defer stmt.Close()
		if sq, ok := stmt.(driver.StmtQueryContext); ok {
			rows, err = sq.QueryContext(ctx, nil)
		} else {
			rows, err = stmt.Query(nil)
		}
		if err != nil {
			return nil, false, err
		}
	}
	defer rows.Close()
	cols := rows.Columns()
	if len(cols) == 0 {
		return nil, false, nil
	}
	dest := make([]driver.Value, len(cols))
	if err := rows.Next(dest); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if b, ok := dest[0].([]byte); ok {
		return string(b), true, nil
	}
	return dest[0], true, nil
}

func querySQLDBSingleValue(ctx context.Context, db *sql.DB, query string) (any, bool, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil || len(cols) == 0 {
		return nil, false, err
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if !rows.Next() {
		return nil, false, rows.Err()
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, false, err
	}
	return vals[0], true, nil
}

func (c *Connector) Mutex() *sync.Mutex {
	return c.mu
}

func (c *Connector) NoHooksConnector() driver.Connector {
	return c.noHooksConnector
}

func (c *Connector) DisableHooks(conn *sql.Conn) error {
	return c.connHooksProvider.DisableHooks(conn)
}

func (c *Connector) EnableHooks(conn *sql.Conn) error {
	return c.connHooksProvider.EnableHooks(conn)
}

func filenameFromDSN(dsn string) string {
	var filename string
	u, err := url.Parse(dsn)
	if err == nil {
		filename = u.Path
	}
	if filename == "" {
		filename = strings.TrimPrefix(dsn, "file:")
		if i := strings.Index(filename, "?"); i > 0 {
			filename = filename[0:i]
		}
	}
	if filename != "" {
		return filepath.Base(filename)
	}
	return ""
}
