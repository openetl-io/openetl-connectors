package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sr"
	"golang.org/x/oauth2"

	"github.com/openetl-io/openetl-connectors/records"
	sdk "github.com/openetl-io/openetl/sdk/go"
	"github.com/openetl-io/openetl/sdk/go/check"
	"github.com/openetl-io/openetl/sdk/go/destination"
	protocolv1 "github.com/openetl-io/openetl/sdk/go/protocol/v1"
)

type DestinationConfig struct {
	Connection
	// Topics are named namespace.table when the pipeline or this sets a
	// namespace, and table otherwise.
	Namespace string `json:"namespace"`
	// Create missing topics. Default true.
	CreateTopics *bool `json:"createTopics"`
	// For created topics; 0: the broker's default.
	Partitions        int32 `json:"partitions"`
	ReplicationFactor int16 `json:"replicationFactor"`
	// The compacted topic holding each writer lane's marker of each epoch.
	// Default _openetl_markers.
	MarkerTopic string `json:"markerTopic"`
	// Transactional IDs are this, the pipeline, the writer lane and the
	// producer's slot, as transactionalID spells them. Default openetl-.
	TransactionalIDPrefix string `json:"transactionalIdPrefix"`
	// Follow each delete with a tombstone for its key.
	Tombstones bool `json:"tombstones"`
}

const (
	defaultMarkerTopic = "_openetl_markers"
	// The source offers no topic whose name starts with it.
	reservedTopics = "_openetl"
	// A writer lane's part of epoch N is a transaction on its producer in
	// slot N mod slots: while N commits, N+1 can be pre-committed and N+2
	// written. A producer's transactional ID names its lane and its slot, so
	// every lane's IDs stay the same across attempts, a lane's new writer
	// fences the lane's old one and no other, and a pool of another size
	// keeps the IDs of the slots both have.
	slots = 3
	// The format of the markers' values. A reader refuses a marker of a later
	// format, whose fields may mean something else.
	markerFormat = 1
	// Without the platform's interval, as a continuous pipeline commits.
	defaultInterval = 10 * time.Second
	idHeader        = "openetl-id"
	opColumn        = "_openetl_op"
	idColumn        = "_openetl_id"
)

type Destination struct {
	cfg DestinationConfig
}

func NewDestination(config []byte) (*Destination, error) {
	cfg := DestinationConfig{MarkerTopic: defaultMarkerTopic, TransactionalIDPrefix: "openetl-"}
	if err := decodeConfig(config, &cfg); err != nil {
		return nil, err
	}
	if err := cfg.validate(records.JSON, records.Avro, records.Protobuf); err != nil {
		return nil, sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_CONFIG_INVALID, err)
	}
	return &Destination{cfg: cfg}, nil
}

func decodeConfig(config []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(config))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_CONFIG_INVALID, fmt.Errorf("kafka: config: %w", err))
	}
	return nil
}

func (d *Destination) Capabilities() destination.Capabilities { return DestinationCapabilities }

// classify gives Kafka's errors their taxonomy codes.
func classify(err error) error {
	var ke *kerr.Error
	switch {
	case err == nil:
		return nil
	case errors.As(err, &ke) && (ke == kerr.SaslAuthenticationFailed || ke == kerr.IllegalSaslState || ke == kerr.UnsupportedSaslMechanism):
		return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_AUTH_INVALID, err)
	case errors.As(err, &ke) && (ke == kerr.TopicAuthorizationFailed || ke == kerr.GroupAuthorizationFailed ||
		ke == kerr.ClusterAuthorizationFailed || ke == kerr.TransactionalIDAuthorizationFailed):
		return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_PERMISSION_DENIED, err)
	case fenced(err):
		return fmt.Errorf("%w: %w", destination.ErrFenced, err)
	case errors.As(err, &ke) && ke.Retriable:
		return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_TRANSIENT, err)
	case unreachable(err):
		return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_TRANSIENT, err)
	}
	if re, ok := errors.AsType[*oauth2.RetrieveError](err); ok && re.Response != nil {
		switch s := re.Response.StatusCode; {
		case s == http.StatusBadRequest || s == http.StatusUnauthorized || s == http.StatusForbidden:
			return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_AUTH_INVALID, err)
		case s >= http.StatusInternalServerError || s == http.StatusTooManyRequests:
			return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_TRANSIENT, err)
		}
	}
	return err
}

// unreachable: no broker answered.
func unreachable(err error) bool {
	_, ok := errors.AsType[net.Error](err)
	return ok && !errors.Is(err, context.Canceled)
}

func (d *Destination) Open(ctx context.Context, cfg destination.OpenConfig) (destination.Writer, error) {
	if cfg.Lane < 0 || cfg.Lane >= DestinationCapabilities.WriterLanes {
		return nil, fmt.Errorf("kafka: writer lane %d of %d", cfg.Lane, DestinationCapabilities.WriterLanes)
	}
	for _, s := range cfg.Streams {
		if !DestinationCapabilities.SupportsMode(s.Mode) {
			return nil, sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_CONFIG_INVALID, fmt.Errorf("kafka: stream %q: Kafka only appends", s.Name))
		}
	}
	if cfg.Scope != destination.ScopePipeline {
		return nil, sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_CONFIG_INVALID, errors.New("kafka: an epoch is one transaction across topics; set delivery.commit.scope to pipeline"))
	}
	reg, err := d.cfg.Registry()
	if err != nil {
		return nil, err
	}
	plain, err := d.cfg.client()
	if err != nil {
		return nil, err
	}
	wctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	w := &writer{
		d: d, cfg: cfg, reg: reg, plain: plain, admin: kadm.NewClient(plain),
		ctx: wctx, cancel: cancel,
		streams: map[string]destination.Stream{},
		encs:    map[string]*streamEncoder{},
		topics:  map[string]bool{},
		held:    map[destination.Epoch][]*kgo.Record{},
		aborted: map[destination.Epoch]error{},
	}
	for _, s := range cfg.Streams {
		w.streams[s.Name] = s
	}
	if err := w.open(ctx); err != nil {
		_ = w.Close(ctx)
		return nil, err
	}
	return w, nil
}

type writer struct {
	d     *Destination
	cfg   destination.OpenConfig
	reg   *sr.Client
	plain *kgo.Client
	admin *kadm.Client
	// Produces outlive the Write that started them.
	ctx    context.Context
	cancel context.CancelFunc

	slots   [slots]*slot
	streams map[string]destination.Stream
	// Only the goroutine that calls Write and PreCommit uses these.
	encs   map[string]*streamEncoder
	topics map[string]bool
	// The records of epochs whose slot still has an earlier epoch's
	// transaction open, which go into the epoch's own once it begins.
	held map[destination.Epoch][]*kgo.Record
	// Only Commit uses this: the epochs whose transaction ended aborted
	// though no newer writer fenced this one, with the error a Commit of
	// one gives until its marker is found.
	aborted map[destination.Epoch]error
}

// slot is one transactional producer.
type slot struct {
	id string
	cl *kgo.Client

	mu sync.Mutex
	// The epoch whose transaction is open; zero for none.
	epoch destination.Epoch
	// When the transaction began.
	begun time.Time
	// The transaction's first failed produce.
	err error
	// Closed once the Commit that is ending the transaction has ended it;
	// nil while none is.
	ending chan struct{}
}

func (s *slot) fail(err error) {
	s.mu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.mu.Unlock()
}

func (s *slot) produced(r *kgo.Record, err error) {
	if err != nil {
		s.fail(produceFailed(r, err))
	}
}

// end marks the slot's transaction ended by Commit.
func (s *slot) end() {
	s.mu.Lock()
	s.epoch = destination.Epoch{}
	if s.ending != nil {
		close(s.ending)
		s.ending = nil
	}
	s.mu.Unlock()
}

// timeout is how long an epoch's transaction may stay open: it opens with
// the epoch's first row, and commits after the next barrier, the record
// write and the previous epoch's commit.
func timeout(interval time.Duration) time.Duration {
	if interval <= 0 {
		interval = defaultInterval
	}
	return 2*interval + txnSlack
}

// txnSlack is a transaction's time beyond its two intervals; tests shorten it.
var txnSlack = time.Minute

func (w *writer) open(ctx context.Context) error {
	if err := w.checkTimeout(ctx); err != nil {
		return err
	}
	if err := w.ensureTopic(ctx, w.d.cfg.MarkerTopic, map[string]*string{"cleanup.policy": kadm.StringPtr("compact")}); err != nil {
		return err
	}
	for i := range w.slots {
		s, err := w.newSlot(ctx, i)
		if err != nil {
			return err
		}
		w.slots[i] = s
	}
	return nil
}

// transactionalID is the ID of the pipeline's producer in the lane's slot:
// PREFIXPIPELINE-LANE-SLOT. It ends in the lane and the slot, two numbers,
// so two producers' IDs differ whatever the pipeline's ID holds.
func transactionalID(prefix, pipeline string, lane, slot int) string {
	return prefix + pipeline + "-" + strconv.Itoa(lane) + "-" + strconv.Itoa(slot)
}

// newSlot starts the producer of the writer's lane's slot i. Initializing
// it fences the producer an earlier attempt had with its transactional ID,
// and settles that producer's transaction: an open one is aborted, one
// being committed finishes.
func (w *writer) newSlot(ctx context.Context, i int) (*slot, error) {
	id := transactionalID(w.d.cfg.TransactionalIDPrefix, w.cfg.Pipeline, w.cfg.Lane, i)
	cl, err := w.d.cfg.client(
		kgo.TransactionalID(id),
		kgo.TransactionTimeout(timeout(w.cfg.CommitInterval)),
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.RecordRetries(10),
		kgo.RecordPartitioner(partitioner()),
	)
	if err != nil {
		return nil, err
	}
	if _, _, err := cl.ProducerID(ctx); err != nil {
		cl.Close()
		return nil, classify(fmt.Errorf("kafka: initialize producer %s: %w", id, err))
	}
	return &slot{id: id, cl: cl}, nil
}

// checkTimeout fails if the brokers would refuse the transactions'
// timeout. Credentials that may not describe the brokers' config skip it.
func (w *writer) checkTimeout(ctx context.Context) error {
	brokers, err := w.admin.ListBrokers(ctx)
	if err != nil {
		return classify(fmt.Errorf("kafka: list brokers: %w", err))
	}
	if len(brokers) == 0 {
		return nil
	}
	rcs, err := w.admin.DescribeBrokerConfigs(ctx, brokers[0].NodeID)
	if err != nil || len(rcs) == 0 || rcs[0].Err != nil {
		return nil
	}
	for _, c := range rcs[0].Configs {
		if c.Key != "transaction.max.timeout.ms" || c.Value == nil {
			continue
		}
		ms, err := strconv.ParseInt(*c.Value, 10, 64)
		if err != nil {
			return nil
		}
		if limit, t := time.Duration(ms)*time.Millisecond, timeout(w.cfg.CommitInterval); t > limit {
			return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_CONFIG_INVALID, fmt.Errorf(
				"kafka: a commit interval of %v needs transactions of %v, above the brokers' transaction.max.timeout.ms, %v; lower delivery.commit.interval or raise the brokers' limit",
				w.cfg.CommitInterval, t, limit))
		}
	}
	return nil
}

// ensureTopic creates topic unless it exists or createTopics is off.
func (w *writer) ensureTopic(ctx context.Context, topic string, configs map[string]*string) error {
	if w.topics[topic] {
		return nil
	}
	td, err := w.admin.ListTopics(ctx, topic)
	if err != nil {
		return classify(fmt.Errorf("kafka: describe topic %s: %w", topic, err))
	}
	if !td.Has(topic) {
		if c := w.d.cfg.CreateTopics; c != nil && !*c {
			return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_CONFIG_INVALID, fmt.Errorf("kafka: topic %s doesn't exist, and createTopics is off", topic))
		}
		if err := w.d.cfg.createTopic(ctx, w.admin, false, topic, configs); err != nil {
			return classify(fmt.Errorf("kafka: create topic %s: %w", topic, err))
		}
	}
	w.topics[topic] = true
	return nil
}

// createTopic creates topic, or with validate only asks the brokers whether
// they would, with the config's partitions and replication factor, or the
// brokers' defaults where it sets none. A topic that exists is no error. A
// partition count or replication factor the brokers refuse, their default
// included, is a config error that names its setting.
func (cfg *DestinationConfig) createTopic(ctx context.Context, adm *kadm.Client, validate bool, topic string, configs map[string]*string) error {
	partitions, rf := cfg.Partitions, cfg.ReplicationFactor
	if partitions == 0 {
		partitions = -1
	}
	if rf == 0 {
		rf = -1
	}
	create := adm.CreateTopics
	if validate {
		create = adm.ValidateCreateTopics
	}
	res, err := create(ctx, partitions, rf, configs, topic)
	if err != nil {
		return err
	}
	r, ok := res[topic]
	if !ok {
		return errors.New("the brokers' answer doesn't have the topic")
	}
	err = r.Err
	if err == nil || errors.Is(err, kerr.TopicAlreadyExists) {
		return nil
	}
	// A broker with no message of its own sends its code's description,
	// which err's text already ends with.
	if ke, ok := errors.AsType[*kerr.Error](err); r.ErrMessage != "" && (!ok || r.ErrMessage != ke.Description) {
		err = fmt.Errorf("%w %s", err, r.ErrMessage)
	}
	if f := cfg.countRefused(err, topic); f != nil {
		return f
	}
	return err
}

// countRefused is err, the brokers' refusal to create topic, as a check's
// failure that names the setting to change, where they refused its
// partition count or its replication factor; nil otherwise. Asked for
// their default, a cluster that has none, as MSK Serverless has no default
// partition count, refuses it so.
func (cfg *DestinationConfig) countRefused(err error, topic string) *check.Failure {
	switch {
	case errors.Is(err, kerr.InvalidPartitions) && cfg.Partitions == 0:
		return partitionsRequired.Wrap(err, "topic", topic)
	case errors.Is(err, kerr.InvalidPartitions):
		return partitionsRefused.Wrap(err, "topic", topic, "partitions", strconv.Itoa(int(cfg.Partitions)))
	case errors.Is(err, kerr.InvalidReplicationFactor) && cfg.ReplicationFactor == 0:
		return replicationRequired.Wrap(err, "topic", topic)
	case errors.Is(err, kerr.InvalidReplicationFactor):
		return replicationRefused.Wrap(err, "topic", topic, "replication_factor", strconv.Itoa(int(cfg.ReplicationFactor)))
	}
	return nil
}

// streamEncoder encodes one stream's rows while its schema stays the same.
type streamEncoder struct {
	schema   *arrow.Schema
	topic    string
	cols     []records.Col
	key      []int
	keyEnc   records.Encoder
	valueEnc records.Encoder
	id, op   int
}

func (w *writer) topic(table string) string {
	ns := w.cfg.Namespace
	if ns == "" {
		ns = w.d.cfg.Namespace
	}
	if ns == "" {
		return table
	}
	return ns + "." + table
}

func (w *writer) encoder(ctx context.Context, stream string, sc *arrow.Schema) (*streamEncoder, error) {
	if e := w.encs[stream]; e != nil && e.schema.Equal(sc) {
		return e, nil
	}
	table, ok := sc.Metadata().GetValue(records.TableKey)
	if !ok {
		table = records.AvroName(stream)
	}
	e := &streamEncoder{schema: sc, topic: w.topic(table), id: -1, op: -1}
	if err := w.ensureTopic(ctx, e.topic, nil); err != nil {
		return nil, err
	}
	cols, err := records.Cols(sc)
	if err != nil {
		return nil, fmt.Errorf("kafka: stream %q: %w", stream, err)
	}
	e.cols = cols
	for i := range cols {
		switch cols[i].Name() {
		case idColumn:
			e.id = i
		case opColumn:
			e.op = i
		}
	}
	names, err := records.KeyColumns(sc, w.streams[stream].PrimaryKey)
	if err != nil {
		return nil, fmt.Errorf("kafka: stream %q: %w", stream, err)
	}
	var keyCols []records.Col
	for _, n := range names {
		i := sc.FieldIndices(n)[0]
		e.key = append(e.key, i)
		keyCols = append(keyCols, cols[i])
	}
	f, allow := w.d.cfg.Format, w.streams[stream].AllowTypeChanges
	if e.valueEnc, err = records.NewEncoder(ctx, f, w.reg, e.topic+"-value", table, cols, allow); err != nil {
		return nil, fmt.Errorf("kafka: stream %q: %w", stream, err)
	}
	if len(keyCols) > 0 {
		if e.keyEnc, err = records.NewEncoder(ctx, f, w.reg, e.topic+"-key", table+"_key", keyCols, allow); err != nil {
			return nil, fmt.Errorf("kafka: stream %q: %w", stream, err)
		}
	}
	w.encs[stream] = e
	return e, nil
}

// txn returns epoch e's slot, with its transaction begun and e's held
// records in it. While the slot's transaction is an earlier epoch's, it
// waits for the Commit that is ending it. Before that Commit has begun,
// with hold, it returns nil: the caller holds e's records, since the
// platform may send that Commit after them, on the stream that brings
// them, which a wait would stop reading. A transform lets the platform
// have one epoch more in flight than a lane has slots.
func (w *writer) txn(ctx context.Context, e destination.Epoch, hold bool) (*slot, error) {
	s := w.slots[e.N%slots]
	for {
		s.mu.Lock()
		open, ending := s.epoch, s.ending
		if open == e {
			s.mu.Unlock()
			return s, nil
		}
		if open.IsZero() {
			err := s.cl.BeginTransaction()
			if err == nil {
				s.epoch, s.begun, s.err = e, time.Now(), nil
			}
			s.mu.Unlock()
			if err != nil {
				return nil, fmt.Errorf("kafka: begin a transaction on %s: %w", s.id, err)
			}
			for _, r := range w.held[e] {
				s.cl.Produce(w.ctx, r, s.produced)
			}
			delete(w.held, e)
			return s, nil
		}
		s.mu.Unlock()
		switch {
		case ending != nil:
			select {
			case <-ending:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case hold:
			return nil, nil
		default:
			return nil, fmt.Errorf("kafka: producer %s still has epoch %d open, writing %d", s.id, open.N, e.N)
		}
	}
}

// outlived: s's transaction has been open as long as its timeout, so the
// brokers may have aborted it, which they report as they do a newer
// producer's fence.
func (w *writer) outlived(s *slot) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return time.Since(s.begun) >= timeout(w.cfg.CommitInterval)
}

// timedOut is epoch e's failure where the brokers aborted its transaction
// on its timeout: transient, since no newer writer need own the lane.
func (w *writer) timedOut(e destination.Epoch, err error) error {
	return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_TRANSIENT, fmt.Errorf("kafka: epoch %d's transaction was open longer than its timeout of %s, so the brokers aborted it: %w", e.N, timeout(w.cfg.CommitInterval), err))
}

// failed classifies a failure of s's transaction of epoch e.
func (w *writer) failed(s *slot, e destination.Epoch, err error) error {
	if fenced(err) && w.outlived(s) {
		return w.timedOut(e, err)
	}
	return classify(err)
}

func (w *writer) Write(ctx context.Context, e destination.Epoch, stream string, batch arrow.RecordBatch) error {
	if _, ok := w.streams[stream]; !ok {
		return fmt.Errorf("kafka: unknown stream %q", stream)
	}
	if batch.NumRows() == 0 {
		return nil
	}
	enc, err := w.encoder(ctx, stream, batch.Schema())
	if err != nil {
		return err
	}
	s, err := w.txn(ctx, e, true)
	if err != nil {
		return err
	}
	produce := func(r *kgo.Record) {
		if s == nil {
			w.held[e] = append(w.held[e], r)
			return
		}
		s.cl.Produce(w.ctx, r, s.produced)
	}
	vals := make([]any, len(enc.cols))
	keyVals := make([]any, len(enc.key))
	for i := range int(batch.NumRows()) {
		for j := range enc.cols {
			if vals[j], err = enc.cols[j].At(batch.Column(j), i); err != nil {
				return fmt.Errorf("kafka: stream %q: %w", stream, err)
			}
		}
		rec := &kgo.Record{Topic: enc.topic}
		if rec.Value, err = enc.valueEnc.Encode(vals); err != nil {
			return fmt.Errorf("kafka: stream %q: %w", stream, err)
		}
		if enc.keyEnc != nil {
			for j, k := range enc.key {
				keyVals[j] = vals[k]
			}
			if rec.Key, err = enc.keyEnc.Encode(keyVals); err != nil {
				return fmt.Errorf("kafka: stream %q: key: %w", stream, err)
			}
		}
		if enc.id >= 0 {
			if id, ok := vals[enc.id].(string); ok {
				rec.Headers = []kgo.RecordHeader{{Key: idHeader, Value: []byte(id)}}
			}
		}
		produce(rec)
		if w.d.cfg.Tombstones && rec.Key != nil && enc.op >= 0 && vals[enc.op] == "delete" {
			produce(&kgo.Record{Topic: enc.topic, Key: rec.Key})
		}
	}
	return nil
}

// batchLimit is the most bytes a batch of records holds: franz-go's
// default ProducerBatchMaxBytes.
const batchLimit = 1000012

// produceFailed is a record's failed produce, naming its topic, and for one
// too large, the limit it passed: the client's, which a record over it
// never fits, or the topic's max.message.bytes, below the client's batches.
func produceFailed(r *kgo.Record, err error) error {
	if !errors.Is(err, kerr.MessageTooLarge) && !errors.Is(err, kerr.RecordListTooLarge) {
		return fmt.Errorf("kafka: a record for %s: %w", r.Topic, err)
	}
	size := len(r.Key) + len(r.Value)
	for _, h := range r.Headers {
		size += len(h.Key) + len(h.Value)
	}
	if size >= batchLimit {
		return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_DATA_INVALID, fmt.Errorf("kafka: a record of %d bytes for %s: %w: a row's record, with its key and headers, must fit in the client's batch limit of %d bytes", size, r.Topic, err, batchLimit))
	}
	return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_CONFIG_INVALID, fmt.Errorf("kafka: a batch of records for %s: %w: the topic's max.message.bytes is below the client's batches of up to %d bytes; raise it to at least that", r.Topic, err, batchLimit))
}

// marker is a writer lane's record of an epoch on the marker topic, in
// the transaction that holds the lane's part of the epoch. The pipeline,
// the generation, the epoch and the lane identify it; a reader ignores
// fields it doesn't know.
type marker struct {
	Format     int    `json:"format"`
	Pipeline   string `json:"pipeline"`
	Generation uint64 `json:"generation"`
	Epoch      uint64 `json:"epoch"`
	Lane       int    `json:"lane"`
}

// markerKey is the key of a lane's markers: PIPELINE/LANE. Compaction
// keeps each lane's newest.
func markerKey(pipeline string, lane int) []byte {
	return []byte(pipeline + "/" + strconv.Itoa(lane))
}

// staged is a writer lane's committable.
type staged struct {
	Slot       int    `json:"slot"`
	Generation uint64 `json:"generation"`
	Epoch      uint64 `json:"epoch"`
	Lane       int    `json:"lane,omitempty"`
	// Where the marker is.
	Partition int32 `json:"partition"`
	Offset    int64 `json:"offset"`
}

// PreCommit adds the lane's marker of the epoch to its transaction and
// flushes it.
func (w *writer) PreCommit(ctx context.Context, e destination.Epoch) (destination.Staged, error) {
	// The platform asks for epoch N's pre-commit once N-3 has committed.
	s, err := w.txn(ctx, e, false)
	if err != nil {
		return nil, err
	}
	value, err := json.Marshal(marker{Format: markerFormat, Pipeline: w.cfg.Pipeline, Generation: e.Generation, Epoch: e.N, Lane: w.cfg.Lane})
	if err != nil {
		return nil, err
	}
	res := s.cl.ProduceSync(ctx, &kgo.Record{Topic: w.d.cfg.MarkerTopic, Key: markerKey(w.cfg.Pipeline, w.cfg.Lane), Value: value})
	if err := s.cl.Flush(ctx); err != nil {
		return nil, err
	}
	rec, err := res.First()
	if err != nil {
		return nil, w.failed(s, e, fmt.Errorf("kafka: epoch %d's marker: %w", e.N, err))
	}
	s.mu.Lock()
	err = s.err
	s.mu.Unlock()
	if err != nil {
		return nil, w.failed(s, e, fmt.Errorf("kafka: epoch %d: %w", e.N, err))
	}
	return json.Marshal(staged{Slot: int(e.N % slots), Generation: e.Generation, Epoch: e.N, Lane: w.cfg.Lane, Partition: rec.Partition, Offset: rec.Offset})
}

// committable is the writer's lane's committable of epoch e, the only one
// it takes.
func (w *writer) committable(e destination.Epoch, committables []destination.Staged) (staged, error) {
	st, err := destination.One(committables)
	if err != nil {
		return staged{}, err
	}
	var desc staged
	if err := json.Unmarshal(st, &desc); err != nil {
		return staged{}, fmt.Errorf("kafka: staged descriptor: %w", err)
	}
	if desc.Lane != w.cfg.Lane {
		return staged{}, fmt.Errorf("kafka: writer lane %d was given lane %d's part of epoch %d", w.cfg.Lane, desc.Lane, e.N)
	}
	return desc, nil
}

// Commit commits the lane's transaction of the epoch. A fenced producer
// means a newer attempt owns the lane, unless the transaction outlived its
// timeout, which the brokers abort it on. A commit franz-go can't confirm
// is settled by aborting it on the same producer, which leaves a commit
// that reached the broker in place; Commit then looks for the lane's marker
// of the epoch, as it does without a transaction open for the epoch, after
// an earlier Commit. Without the marker, an epoch that outlived its timeout
// or that this abort ended fails as transient, in a Commit again too; one
// aborted otherwise was fenced.
func (w *writer) Commit(ctx context.Context, e destination.Epoch, committables []destination.Staged) (destination.Committed, error) {
	desc, err := w.committable(e, committables)
	if err != nil {
		return destination.Committed{}, err
	}
	s := w.slots[desc.Slot%slots]
	s.mu.Lock()
	open := s.epoch == e
	if open {
		s.ending = make(chan struct{})
	}
	s.mu.Unlock()
	outlived := open && w.outlived(s)
	if open {
		ended, settled := endTxn(ctx, s)
		s.end()
		switch {
		case ended == nil:
			return destination.Committed{}, nil
		case outlived:
			w.aborted[e] = w.timedOut(e, ended)
		case fenced(ended):
			return destination.Committed{}, fmt.Errorf("%w: kafka: commit epoch %d: %w", destination.ErrFenced, e.N, ended)
		case settled:
			w.aborted[e] = sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_TRANSIENT, fmt.Errorf("kafka: epoch %d's commit failed, and its transaction was aborted: %w", e.N, ended))
		}
	}
	ok, err := w.applied(ctx, e, desc)
	switch {
	case err != nil:
		return destination.Committed{}, err
	case ok:
		delete(w.aborted, e)
		return destination.Committed{}, nil
	case w.aborted[e] != nil:
		return destination.Committed{}, w.aborted[e]
	}
	return destination.Committed{}, fmt.Errorf("%w: kafka: epoch %d's transaction was aborted", destination.ErrFenced, e.N)
}

// endTxn commits the slot's transaction, and settles a commit that failed
// other than by a fence by aborting the transaction. settled: that abort
// ended a transaction still this producer's, which INVALID_TXN_STATE, as
// after a newer writer's or the brokers' abort, says it wasn't.
func endTxn(ctx context.Context, s *slot) (ended error, settled bool) {
	ended = s.cl.EndTransaction(ctx, kgo.TryCommit)
	if ended == nil || fenced(ended) {
		return ended, false
	}
	// The abort's success says nothing of the commit's: the marker does.
	if aerr := s.cl.EndTransaction(ctx, kgo.TryAbort); aerr != nil {
		if fenced(aerr) {
			return aerr, false
		}
		return ended, false
	}
	return ended, !errors.Is(ended, kerr.InvalidTxnState)
}

func fenced(err error) bool {
	return errors.Is(err, kerr.ProducerFenced) || errors.Is(err, kerr.InvalidProducerEpoch)
}

// Recover reports whether the lane's part of the epoch committed: Applied
// if its marker is visible, else Lost, since the destination keeps no copy
// of it. Open has settled every transaction an earlier writer of the lane
// left, so the answer is final, and touched no other lane's.
func (w *writer) Recover(ctx context.Context, _ uint64, e destination.Epoch, committables []destination.Staged) (destination.Recovery, error) {
	if e.IsZero() {
		return destination.Applied, nil
	}
	desc, err := w.committable(e, committables)
	if err != nil {
		return 0, err
	}
	ok, err := w.applied(ctx, e, desc)
	switch {
	case err != nil:
		return 0, err
	case ok:
		return destination.Applied, nil
	}
	return destination.Lost, nil
}

// applied says whether a committed transaction holds the lane's marker of
// epoch e: at desc's offset, where the lane's PreCommit put it, or later in
// the partition, where a redo of the lane's part of e puts it again. It
// reads the partition uncommitted, up to the end it has when applied
// starts, and settles each such marker by its producer's next control
// record, so that no other transaction open in the partition holds it up.
// The lane's own transactions have ended by then, or are ending: opening
// the writer fenced the lane's earlier producers, and Commit ended its own.
func (w *writer) applied(ctx context.Context, e destination.Epoch, desc staged) (bool, error) {
	topic := w.d.cfg.MarkerTopic
	cl, err := w.d.cfg.client(
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {desc.Partition: kgo.NewOffset().At(desc.Offset)}}),
		kgo.FetchIsolationLevel(kgo.ReadUncommitted()),
		kgo.KeepControlRecords(),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
	)
	if err != nil {
		return false, err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	ends, err := kadm.NewClient(cl).ListEndOffsets(ctx, topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return false, classify(fmt.Errorf("kafka: the end of %s: %w", topic, err))
	}
	end, ok := ends.Lookup(topic, desc.Partition)
	switch {
	case !ok:
		return false, fmt.Errorf("kafka: %s has no partition %d", topic, desc.Partition)
	case end.Offset <= desc.Offset:
		return false, nil
	}
	want := marker{Pipeline: w.cfg.Pipeline, Generation: e.Generation, Epoch: e.N, Lane: desc.Lane}
	key := markerKey(w.cfg.Pipeline, desc.Lane)
	// The producers whose open transaction holds the marker.
	holding := map[int64]bool{}
	for {
		fs := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return false, sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_TRANSIENT, fmt.Errorf("kafka: lane %d's marker of epoch %d: %w", desc.Lane, e.N, err))
		}
		var ferr error
		fs.EachError(func(_ string, _ int32, err error) { ferr = errors.Join(ferr, err) })
		if ferr != nil {
			if errors.Is(ferr, kerr.OffsetOutOfRange) {
				return false, nil
			}
			return false, classify(fmt.Errorf("kafka: lane %d's marker of epoch %d: %w", desc.Lane, e.N, ferr))
		}
		for _, r := range fs.Records() {
			switch {
			case r.Offset < desc.Offset:
				continue
			case r.Attrs.IsControl():
				if holding[r.ProducerID] {
					if commits(r) {
						return true, nil
					}
					delete(holding, r.ProducerID)
				}
			case r.Attrs.IsTransactional() && bytes.Equal(r.Key, key):
				is, err := isMarker(r.Value, want)
				if err != nil {
					return false, fmt.Errorf("kafka: the record at offset %d of %s's partition %d: %w", r.Offset, topic, desc.Partition, err)
				}
				if is {
					holding[r.ProducerID] = true
				}
			}
			if r.Offset >= end.Offset-1 && len(holding) == 0 {
				return false, nil
			}
		}
	}
}

// commits says whether a control record commits its transaction.
func commits(r *kgo.Record) bool {
	var k kmsg.ControlRecordKey
	return k.ReadFrom(r.Key) == nil && k.Type == kmsg.ControlRecordKeyTypeCommit
}

// isMarker says whether value is want's marker, by the fields that identify
// it. A value that isn't a marker of markerFormat isn't; one of a later
// format is an error.
func isMarker(value []byte, want marker) (bool, error) {
	var m marker
	if json.Unmarshal(value, &m) != nil || m.Format < markerFormat {
		return false, nil
	}
	if m.Format > markerFormat {
		return false, fmt.Errorf("a marker in format %d, which a newer version of the connector writes; this one reads format %d", m.Format, markerFormat)
	}
	return m.Pipeline == want.Pipeline && m.Generation == want.Generation && m.Epoch == want.Epoch && m.Lane == want.Lane, nil
}

func (w *writer) Close(context.Context) error {
	w.cancel()
	for _, s := range w.slots {
		if s != nil {
			s.cl.Close()
		}
	}
	w.plain.Close()
	return nil
}
