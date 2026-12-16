package ha

import (
	"database/sql"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type Option func(*Connector)

func WithName(name string) Option {
	return func(c *Connector) {
		c.name = name
	}
}

func WithExtensions(extensions ...string) Option {
	return func(c *Connector) {
		if len(extensions) > 0 {
			c.extensions = extensions
		}
	}
}

type EmbeddedNatsConfig struct {
	Name           string
	Port           int
	StoreDir       string
	User           string
	Pass           string
	File           string
	MaxPayload     int32
	WebSocketPort  int
	WebSocketNoTLS bool
	EnableLogs     bool
}

func (e EmbeddedNatsConfig) empty() bool {
	return e.Name == "" && e.Port == 0 && e.StoreDir == "" &&
		e.User == "" && e.Pass == "" && e.File == "" && e.WebSocketPort == 0 && !e.EnableLogs
}

func WithEmbeddedNatsConfig(cfg *EmbeddedNatsConfig) Option {
	return func(c *Connector) {
		c.embeddedNatsConfig = cfg
	}
}

func WithNatsOptions(options ...nats.Option) Option {
	return func(c *Connector) {
		if len(options) > 0 {
			c.natsOptions = append(c.natsOptions, options...)
		}
	}
}

func WithReplicationURL(url string) Option {
	return func(c *Connector) {
		c.replicationURL = url
	}
}

func WithReplicationStream(stream string) Option {
	return func(c *Connector) {
		c.replicationStream = stream
	}
}

func WithDeliverPolicy(deliverPolicy string) Option {
	return func(c *Connector) {
		c.deliverPolicy = deliverPolicy
	}
}

func WithReplicationID(id string) Option {
	return func(c *Connector) {
		c.replicationID = id
	}
}

func WithReplicationPublisher(pub Publisher) Option {
	return func(c *Connector) {
		c.publisher = pub
	}
}

func WithReplicationSubscriber(sub Subscriber) Option {
	return func(c *Connector) {
		c.subscriber = sub
	}
}

func WithChangeSetInterceptor(interceptor ChangeSetInterceptor) Option {
	return func(c *Connector) {
		c.interceptor = interceptor
	}
}

func WithDBSnapshotter(snap DBSnapshotter) Option {
	return func(c *Connector) {
		c.snapshotter = snap
	}
}

func WithPublisherTimeout(timeout time.Duration) Option {
	return func(c *Connector) {
		c.publisherTimeout = timeout
	}
}

func WithAsyncPublisher() Option {
	return func(c *Connector) {
		c.asyncPublisher = true
	}
}

func WithSnapshotInterval(interval time.Duration) Option {
	return func(c *Connector) {
		c.snapshotInterval = interval
	}
}

func WithStreamMaxAge(maxAge time.Duration) Option {
	return func(c *Connector) {
		c.streamMaxAge = maxAge
	}
}

// WithMetadataRetention configures automatic retention and background compaction
// for internal HA metadata tables (such as ha_lww_versions tombstones and
// COMMITTED rows in ha_2pc_transactions).
func WithMetadataRetention(ttl time.Duration) Option {
	return func(c *Connector) {
		c.metadataRetention = ttl
	}
}

func WithBackupFn(fn BackupFn) Option {
	return func(c *Connector) {
		if fn != nil {
			c.backupFn = fn
		}
	}
}

func WithReplicas(replicas int) Option {
	return func(c *Connector) {
		c.replicas = replicas
	}
}

func WithDisableDDLSync() Option {
	return func(c *Connector) {
		c.disableDDLSync = true
	}
}

func WithRowIdentify(i RowIdentify) Option {
	return func(c *Connector) {
		c.rowIdentify = i
	}
}

func WithLeaderElectionLocalTarget(localEndpoint string) Option {
	return func(c *Connector) {
		c.leaderElectionLocalTarget = localEndpoint
	}
}

func WithLeaderProvider(p LeaderProvider) Option {
	return func(c *Connector) {
		c.leaderProvider = p
	}
}

func WithWaitFor(ch chan struct{}) Option {
	return func(c *Connector) {
		c.waitFor = ch
	}
}

func WithAutoStart(enabled bool) Option {
	return func(c *Connector) {
		c.autoStart = enabled
	}
}

func WithForcePublishBeforeStart(enabled bool) Option {
	return func(c *Connector) {
		c.forcePublishBeforeStart = enabled
	}
}

func WithClusterSize(size int) Option {
	return func(c *Connector) {
		c.clusterSize = size
	}
}

func WithCDCPublisher(p CDCPublisher) Option {
	return func(c *Connector) {
		c.cdcPublisher = p
	}
}

func WithGrpcPort(port int) Option {
	return func(c *Connector) {
		c.grpcPort = port
	}
}

func WithGrpcTimeout(timeout time.Duration) Option {
	return func(c *Connector) {
		c.grpcTimeout = timeout
	}
}

func WithGrpcToken(token string) Option {
	return func(c *Connector) {
		c.grpcToken = token
	}
}

func WithGrpcInsecure(insecure bool) Option {
	return func(c *Connector) {
		c.grpcInsecure = insecure
	}
}

func WithProxiedDB(db *sql.DB) Option {
	return func(c *Connector) {
		c.proxiedDB = db
	}
}

func WithProxiedPositionProvider(provider ProxiedPositionProvider) Option {
	return func(c *Connector) {
		c.proxiedPositionProvider = provider
	}
}

func WithOutboxBatchSize(batchSize int) Option {
	return func(c *Connector) {
		c.outboxBatchSize = batchSize
	}
}

// WithOpenTelemetry enables instrumentation using the supplied providers.
// A nil provider uses the corresponding global OpenTelemetry provider.
func WithOpenTelemetry(meterProvider metric.MeterProvider, tracerProvider trace.TracerProvider) Option {
	return func(c *Connector) {
		c.otelEnabled = true
		c.otelMeterProvider = meterProvider
		c.otelTracerProvider = tracerProvider
	}
}

func WithQueryRouter(re *regexp.Regexp) Option {
	return func(c *Connector) {
		c.queryRouter = re
	}
}

func NameToOptions(name string, baseDriver string) (string, []Option, error) {
	dsn := name
	var queryParams string
	if i := strings.Index(name, "?"); i != -1 {
		dsn = name[0:i]
		queryParams = name[i+1:]
	}
	if queryParams == "" {
		return dsn, nil, nil
	}
	values, err := url.ParseQuery(queryParams)
	if err != nil {
		return "", nil, err
	}

	// Sort the keys to ensure deterministic order
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var (
		opts       []Option
		dsnOptions []string
		natsConfig EmbeddedNatsConfig

		twoPhaseCommitTimeout = 60 * time.Second
		twoPhaseCommitPeers   = make(map[string]string)
	)
	for _, k := range keys {
		v := values[k]
		if len(v) == 0 {
			continue
		}
		value := v[0]
		switch k {
		case "name":
			opts = append(opts, WithName(value))
		case "rowIdentify":
			var rowIdentify RowIdentify
			switch value {
			case string(PK):
				rowIdentify = PK
			case string(Rowid):
				rowIdentify = Rowid
			case string(Full):
				rowIdentify = Full
			default:
				return "", nil, fmt.Errorf("invalid rowIdentify value. Use pk, rowid or full")
			}
			opts = append(opts, WithRowIdentify(rowIdentify))
		case "replicationURL":
			opts = append(opts, WithReplicationURL(value))
		case "replicationStream":
			opts = append(opts, WithReplicationStream(value))
		case "deliverPolicy":
			opts = append(opts, WithDeliverPolicy(value))
		case "publisherTimeout":
			timeout, err := time.ParseDuration(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid publisherTimeout: %w", err)
			}
			opts = append(opts, WithPublisherTimeout(timeout))
		case "asyncPublisher":
			b, err := strconv.ParseBool(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid asyncPublisher: %w", err)
			}
			if b {
				opts = append(opts, WithAsyncPublisher())
			}
		case "replID", "replicationID":
			opts = append(opts, WithReplicationID(value))
		case "clusterSize":
			size, err := strconv.Atoi(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid clusterSize: %w", err)
			}
			opts = append(opts, WithClusterSize(size))
		case "replicas":
			replicas, err := strconv.Atoi(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid replicas: %w", err)
			}
			opts = append(opts, WithReplicas(replicas))
		case "streamMaxAge":
			maxAge, err := time.ParseDuration(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid streamMaxAge: %w", err)
			}
			opts = append(opts, WithStreamMaxAge(maxAge))
		case "metadataRetention":
			retention, err := time.ParseDuration(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid metadataRetention: %w", err)
			}
			opts = append(opts, WithMetadataRetention(retention))
		case "snapshotInterval":
			interval, err := time.ParseDuration(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid snapshotInterval: %w", err)
			}
			opts = append(opts, WithSnapshotInterval(interval))
		case "natsName":
			natsConfig.Name = value
		case "natsPort":
			port, err := strconv.Atoi(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid natsPort: %w", err)
			}
			natsConfig.Port = port
		case "natsWebSocketPort":
			port, err := strconv.Atoi(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid natsWebSocketPort: %w", err)
			}
			natsConfig.WebSocketPort = port
		case "natsWebSocketNoTLS":
			noTLS, err := strconv.ParseBool(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid natsWebSocketNoTLS: %w", err)
			}
			natsConfig.WebSocketNoTLS = noTLS
		case "natsEnableLogs":
			enableLogs, err := strconv.ParseBool(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid natsEnableLogs: %w", err)
			}
			natsConfig.EnableLogs = enableLogs
		case "natsConfigFile":
			natsConfig.File = value
		case "natsStoreDir":
			natsConfig.StoreDir = value
		case "natsUser":
			natsConfig.User = value
		case "natsPass":
			natsConfig.Pass = value
		case "natsMaxPayload":
			maxPayload, err := strconv.ParseInt(value, 10, 32)
			if err != nil {
				return "", nil, fmt.Errorf("invalid natsMaxPayload: %w", err)
			}
			natsConfig.MaxPayload = int32(maxPayload)
		case "disableDDLSync":
			disable, err := strconv.ParseBool(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid disableDDLSync: %w", err)
			}
			if disable {
				opts = append(opts, WithDisableDDLSync())
			}
		case "disablePublisher":
			disable, err := strconv.ParseBool(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid disablePublisher: %w", err)
			}
			if disable {
				opts = append(opts, WithReplicationPublisher(NewNoopPublisher()))
			}
		case "disableSubscriber":
			disable, err := strconv.ParseBool(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid disableSubscriber: %w", err)
			}
			if disable {
				opts = append(opts, WithReplicationSubscriber(NewNoopSubscriber()))
			}
		case "disableDBSnapshotter":
			disable, err := strconv.ParseBool(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid disableDBSnapshotter: %w", err)
			}
			if disable {
				opts = append(opts, WithDBSnapshotter(NewNoopSnapshotter()))
			}
		case "grpcPort":
			port, err := strconv.Atoi(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid grpcPort: %w", err)
			}
			opts = append(opts, WithGrpcPort(port))
		case "grpcTimeout":
			timeout, err := time.ParseDuration(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid grpcTimeout: %w", err)
			}
			opts = append(opts, WithGrpcTimeout(timeout))
		case "grpcToken":
			opts = append(opts, WithGrpcToken(value))
		case "grpcInsecure":
			insecure, err := strconv.ParseBool(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid grpcInsecure: %w", err)
			}
			opts = append(opts, WithGrpcInsecure(insecure))
		case "leaderProvider":
			typ, target, ok := strings.Cut(value, ":")
			if !ok {
				return "", nil, fmt.Errorf("invalid leaderStrategy. Use leaderStrategy=dynamic:http://localhost:8080 or leaderStrategy=static:http://host:port")
			}
			switch typ {
			case "dynamic":
				opts = append(opts, WithLeaderElectionLocalTarget(target))
			case "static":
				opts = append(opts, WithLeaderProvider(&StaticLeader{
					Target: target,
				}))
			default:
				return "", nil, fmt.Errorf("invalid leaderStrategy, prefix with static or dynamic option. Examples: leaderStrategy=dynamic:http://localhost:8080 or leaderStrategy=static:http://host:port")
			}
		case "queryRouter":
			re, err := regexp.Compile(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid queryRouter: %w", err)
			}
			opts = append(opts, WithQueryRouter(re))
		case "autoStart":
			autoStart, err := strconv.ParseBool(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid autoStart: %w", err)
			}
			opts = append(opts, WithAutoStart(autoStart))
		case "forcePublishBeforeStart":
			forcePublishBeforeStart, err := strconv.ParseBool(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid forcePublishBeforeStart: %w", err)
			}
			opts = append(opts, WithForcePublishBeforeStart(forcePublishBeforeStart))
		case "2pcPeers":
			for _, peer := range strings.Split(value, ",") {
				//host(token),host2(token2)
				host, token, _ := strings.Cut(peer, "(")
				twoPhaseCommitPeers[host] = strings.TrimSuffix(token, ")")
			}
		case "2pcTimeout":
			twoPhaseCommitTimeout, err = time.ParseDuration(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid 2pcTimeout: %w", err)
			}
		case "outboxBatchSize":
			batchSize, err := strconv.Atoi(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid outboxBatchSize: %w", err)
			}
			opts = append(opts, WithOutboxBatchSize(batchSize))
		case "otel":
			enableGlobalOtel, err := strconv.ParseBool(value)
			if err != nil {
				return "", nil, fmt.Errorf("invalid otel: %w", err)
			}
			if enableGlobalOtel {
				opts = append(opts, WithOpenTelemetry(nil, nil))
			}
		case "conflictResolution":
			typ, col, hasCol := strings.Cut(value, ":")
			switch strings.ToLower(strings.TrimSpace(typ)) {
			case "lww":
				if hasCol {
					col = strings.TrimSpace(col)
					if col == "" {
						return "", nil, fmt.Errorf("invalid conflictResolution %q: column name cannot be empty", value)
					}
					opts = append(opts, WithChangeSetInterceptor(NewColumnLWWInterceptor(col)))
				} else {
					opts = append(opts, WithChangeSetInterceptor(NewLastWriterWinsInterceptor()))
				}
			case "column":
				col = strings.TrimSpace(col)
				if !hasCol || col == "" {
					return "", nil, fmt.Errorf("invalid conflictResolution %q: use conflictResolution=column:<column_name>", value)
				}
				opts = append(opts, WithChangeSetInterceptor(NewColumnLWWInterceptor(col)))
			case "none", "noop":
				opts = append(opts, WithChangeSetInterceptor(NewNoopInterceptor()))
			default:
				return "", nil, fmt.Errorf("invalid conflictResolution %q: use lww, lww:<column>, column:<column>, or noop", value)
			}
		default:
			for _, v := range values[k] {
				dsnOptions = append(dsnOptions, fmt.Sprintf("%s=%s", k, v))
			}
		}
	}

	if !natsConfig.empty() {
		opts = append(opts, WithEmbeddedNatsConfig(&natsConfig))
	}

	if len(twoPhaseCommitPeers) > 0 {
		pub, err := NewTwoPhaseCommitPublisher(twoPhaseCommitPeers, twoPhaseCommitTimeout)
		if err != nil {
			return "", nil, err
		}
		opts = append(opts, WithReplicationPublisher(pub))
	}

	// Sort DSN options to ensure deterministic order
	slices.Sort(dsnOptions)

	if len(dsnOptions) > 0 {
		dsn = fmt.Sprintf("%s?%s", dsn, strings.Join(dsnOptions, "&"))
	}
	return dsn, opts, nil
}
