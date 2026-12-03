package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/openetl-io/openetl-connectors/keysplit"
	sdk "github.com/openetl-io/openetl/sdk/go"
	protocolv1 "github.com/openetl-io/openetl/sdk/go/protocol/v1"
	"github.com/openetl-io/openetl/sdk/go/source"
)

type SourceConfig struct {
	// A connection URL or a keyword/value connection string.
	DSN sdk.Secret `json:"dsn"`
	// Default "public".
	Schema string `json:"schema"`
	// The tables and views to offer as streams. Empty: every one in the
	// schema.
	Tables []string `json:"tables"`
	// Rows per query on a table with a read order (table.order); each chunk
	// ends at a resume point. Default 100000.
	ChunkRows int `json:"chunkRows"`
	// Approximate bytes of values per Arrow batch. Default 4 MiB.
	BatchBytes int `json:"batchBytes"`
	// The publication that tables read with cdc are in. Created, or given
	// the tables it lacks, if the user may. Default "openetl".
	Publication string `json:"publication"`
	// The replication slot tables read with cdc are read through. Default:
	// one named after the pipeline, openetl_<pipeline>.
	Slot string `json:"slot"`
	// Rows per chunk of a cdc table's snapshot, which is held in memory
	// until the log catches up with it, a chunk per connection reading it.
	// Default 10000.
	SnapshotChunkRows int `json:"snapshotChunkRows"`
	// The most connections a read holds to read tables, as many as it has
	// lanes up to this; a cdc read's replication connection is one more.
	// Default 4.
	MaxConnections int `json:"maxConnections"`
	TLS
}

// Source reads tables and views: a full refresh reads a table's rows, an
// incremental read the rows from a cursor column's floor on, and cdc reads
// its changes through a logical replication slot (cdc.go). A table with a
// primary key, or else a unique index on NOT NULL columns, is read in that
// key's order, or (cursor, key) order, a chunk per query, so a resumed read
// yields exactly the rows after its last chunk, within its key range if it's
// read in splits (source_splits.go). A table with neither is read in a single
// query.
type Source struct {
	cfg  SourceConfig
	conn *pgx.ConnConfig

	mu sync.Mutex
	// The cdc read running, which Committed acknowledges on.
	reader *cdcReader
	keysplit.Reads
}

var _ source.Source = (*Source)(nil)

func NewSource(config []byte) (*Source, error) {
	cfg := SourceConfig{Schema: "public", ChunkRows: 100_000, BatchBytes: 4 << 20, Publication: "openetl", SnapshotChunkRows: 10_000, MaxConnections: 4}
	dec := json.NewDecoder(bytes.NewReader(config))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("postgres: config: %w", err)
	}
	switch {
	case cfg.DSN.IsZero():
		return nil, errors.New("postgres: config needs a dsn")
	case cfg.ChunkRows <= 0 || cfg.BatchBytes <= 0 || cfg.SnapshotChunkRows <= 0 || cfg.MaxConnections <= 0:
		return nil, errors.New("postgres: chunkRows, batchBytes, snapshotChunkRows and maxConnections must be positive")
	case cfg.Publication == "":
		return nil, errors.New("postgres: publication can't be empty")
	case len(cfg.Slot) > 63 || strings.Trim(cfg.Slot, "abcdefghijklmnopqrstuvwxyz0123456789_") != "":
		return nil, errors.New("postgres: slot names are up to 63 lowercase letters, digits and underscores")
	}
	cc, err := pgx.ParseConfig(cfg.DSN.Reveal())
	if err != nil {
		return nil, fmt.Errorf("postgres: dsn: %w", err)
	}
	if err := cfg.TLS.apply(&cc.Config); err != nil {
		return nil, err
	}
	// Text values, and the keys that resume a read, are spelled in these.
	for k, v := range map[string]string{"DateStyle": "ISO, YMD", "TimeZone": "UTC", "IntervalStyle": "iso_8601", "extra_float_digits": "3", "bytea_output": "hex"} {
		cc.RuntimeParams[k] = v
	}
	return &Source{cfg: cfg, conn: cc}, nil
}

type table struct {
	name string
	cols []sourceColumn
	// Indexes into cols, in key order.
	key []int
	// The columns a read orders by, as indexes into cols: the key, or without
	// one, the columns of a unique index that are all NOT NULL; none if the
	// table has neither.
	order []int
	// pg_class.relreplident: what the log says of an update's or delete's
	// old row.
	replident byte
}

type sourceColumn struct {
	name    string
	oid     uint32
	typmod  int32
	notNull bool
	// The dimensions an array column was declared with, which Postgres
	// doesn't hold its values to; 0 if it didn't say, as a view's don't.
	dims int32
}

func (s *Source) Discover(ctx context.Context) (source.Catalog, error) {
	conn, err := pgx.ConnectConfig(ctx, s.conn)
	if err != nil {
		return source.Catalog{}, classify(fmt.Errorf("postgres: connect: %w", err))
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	tables, err := s.tables(ctx, conn)
	if err != nil {
		return source.Catalog{}, err
	}
	var c source.Catalog
	for _, t := range tables {
		b, err := newBatcher(memory.DefaultAllocator, t.cols)
		if err != nil {
			return source.Catalog{}, fmt.Errorf("postgres: %s: %w", t.name, err)
		}
		b.release()
		// No CursorField: nothing in the catalog shows that a column orders
		// new and changed rows. A sequence's or a clock's values are taken
		// before commit, so a lower one can commit after a read's highest.
		cs := source.CatalogStream{Name: t.name, SplitsByKey: len(t.key) > 0, Replay: source.Exact, SyncModes: []source.SyncMode{source.FullRefresh}}
		if slices.ContainsFunc(t.cols, func(c sourceColumn) bool { return cursorTypes[c.oid] }) {
			cs.SyncModes = append(cs.SyncModes, source.Incremental)
		}
		// The log names an update's or delete's row by its primary key, or
		// with replica identity full by all of it.
		cdc := len(t.key) > 0 && (t.replident == 'd' || t.replident == 'f')
		if cdc {
			cs.SyncModes, cs.Seq = append(cs.SyncModes, source.CDC), seqType
		}
		cs.Schema = nullability(b.declared, t, cdc)
		for _, i := range t.key {
			cs.PrimaryKey = append(cs.PrimaryKey, t.cols[i].name)
		}
		c.Streams = append(c.Streams, cs)
	}
	return c, nil
}

// nullability is decl with the columns that never hold a null marked so:
// those NOT NULL in the table, except where a CDC read carries nulls, as a
// delete's row does in every column but its key.
func nullability(decl *arrow.Schema, t table, cdc bool) *arrow.Schema {
	fields := decl.Fields()
	for i, c := range t.cols {
		fields[i].Nullable = !c.notNull || cdc && !slices.Contains(t.key, i)
	}
	return arrow.NewSchema(fields, nil)
}

// tables lists the configured tables, in name order.
func (s *Source) tables(ctx context.Context, conn *pgx.Conn) ([]table, error) {
	rows, err := conn.Query(ctx, `SELECT c.relname, c.relreplident::text, a.attname, a.atttypid, a.atttypmod, a.attnotnull, a.attndims,
			coalesce((SELECT k.ord FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) WHERE k.attnum = a.attnum), 0)
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
		LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary
		WHERE n.nspname = $1 AND c.relkind IN ('r', 'p', 'v', 'm') AND NOT c.relispartition
			AND (coalesce(cardinality($2::text[]), 0) = 0 OR c.relname = ANY($2))
		ORDER BY c.relname, a.attnum`, s.cfg.Schema, s.cfg.Tables)
	if err != nil {
		return nil, fmt.Errorf("postgres: list tables: %w", err)
	}
	var out []table
	var keyPos []int
	finish := func() {
		if len(out) == 0 {
			return
		}
		t := &out[len(out)-1]
		for pos := 1; ; pos++ {
			i := indexOf(keyPos, pos)
			if i < 0 {
				break
			}
			t.key = append(t.key, i)
		}
	}
	for rows.Next() {
		var name, replident string
		var c sourceColumn
		var pos int64
		if err := rows.Scan(&name, &replident, &c.name, &c.oid, &c.typmod, &c.notNull, &c.dims, &pos); err != nil {
			return nil, fmt.Errorf("postgres: list tables: %w", err)
		}
		if len(out) == 0 || out[len(out)-1].name != name {
			finish()
			out = append(out, table{name: name, replident: replident[0]})
			keyPos = keyPos[:0]
		}
		t := &out[len(out)-1]
		t.cols = append(t.cols, c)
		keyPos = append(keyPos, int(pos))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: list tables: %w", err)
	}
	finish()
	for _, want := range s.cfg.Tables {
		if !hasTable(out, want) {
			return nil, fmt.Errorf("postgres: no table %q in schema %q", want, s.cfg.Schema)
		}
	}
	if err := s.orders(ctx, conn, out); err != nil {
		return nil, err
	}
	return out, nil
}

// orders sets each table's read order: its primary key, or else the unique
// index with the fewest columns, then the first by name, among those with
// neither a predicate nor expressions whose columns are all NOT NULL and
// each in its column's collation, which no two rows share as the read
// compares them. An index in another collation, such as "C" on a
// case-insensitive column, can hold keys the read finds equal. An index
// being built or that failed to build may hold duplicates, so it isn't one,
// and nor is one on a table other tables inherit from: the read reads their
// rows too, which its index doesn't cover.
func (s *Source) orders(ctx context.Context, conn *pgx.Conn, tables []table) error {
	rows, err := conn.Query(ctx, `SELECT DISTINCT ON (c.relname) c.relname,
			(SELECT array_agg(a.attname ORDER BY k.ord) FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
				JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum WHERE k.ord <= i.indnkeyatts)
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_class ic ON ic.oid = i.indexrelid
		WHERE n.nspname = $1 AND i.indisunique AND i.indisvalid AND i.indpred IS NULL AND i.indexprs IS NULL
			AND NOT EXISTS (SELECT FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
				JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
				WHERE k.ord <= i.indnkeyatts AND (NOT a.attnotnull OR i.indcollation[(k.ord - 1)::int] <> a.attcollation))
			AND NOT (c.relkind = 'r' AND EXISTS (SELECT FROM pg_inherits h WHERE h.inhparent = c.oid))
		ORDER BY c.relname, i.indisprimary DESC, i.indnkeyatts, ic.relname`, s.cfg.Schema)
	if err != nil {
		return classify(fmt.Errorf("postgres: list indexes: %w", err))
	}
	index := map[string][]string{}
	for rows.Next() {
		var name string
		var cols []string
		if err := rows.Scan(&name, &cols); err != nil {
			return fmt.Errorf("postgres: list indexes: %w", err)
		}
		index[name] = cols
	}
	if err := rows.Err(); err != nil {
		return classify(fmt.Errorf("postgres: list indexes: %w", err))
	}
	for i := range tables {
		t := &tables[i]
		if len(t.key) > 0 {
			t.order = t.key
			continue
		}
		for _, name := range index[t.name] {
			j := slices.IndexFunc(t.cols, func(c sourceColumn) bool { return c.name == name })
			if j < 0 {
				t.order = nil
				break
			}
			t.order = append(t.order, j)
		}
	}
	return nil
}

// orderKey is what a state names the read order by: nothing for the
// primary key, and a unique index's columns otherwise, since another index
// can take its place.
func (t table) orderKey() []string {
	if len(t.key) > 0 {
		return nil
	}
	names := make([]string, len(t.order))
	for i, j := range t.order {
		names[i] = t.cols[j].name
	}
	return names
}

// sameOrder fails a read resumed in another order than the one its state
// was read in, which only a read from the start carries on from, or without
// one. A split's range is of its order's first column, so it holds before
// its first row. Only a read in an order has a position or a range.
func sameOrder(t table, st sourceState) error {
	if st.After == nil && st.Lo == nil && st.Hi == nil || len(t.order) > 0 && slices.Equal(st.Key, t.orderKey()) {
		return nil
	}
	was := "its primary key"
	if st.Key != nil {
		was = "columns " + strings.Join(st.Key, ", ")
	}
	return positionLost("postgres: %s was read in the order of %s, and is now read in another, or in none; it's read again from the start", t.name, was)
}

func indexOf(xs []int, x int) int {
	for i, v := range xs {
		if v == x {
			return i
		}
	}
	return -1
}

func hasTable(ts []table, name string) bool {
	for _, t := range ts {
		if t.name == name {
			return true
		}
	}
	return false
}

type sourceState struct {
	// The read order's columns of the last row read, spelled as text; in an
	// incremental read, its cursor value first.
	After []string `json:"after,omitempty"`
	// The unique index's columns that a table without a primary key is read
	// in the order of: see orderKey.
	Key []string `json:"key,omitempty"`
	// Set once a table without a read order has been read.
	Done bool `json:"done,omitempty"`
	// An incremental read's cursor floor, inclusive, and the highest value
	// it reads, set when it starts, as text. A completed read's Until is the
	// next read's Since.
	Since *string `json:"since,omitempty"`
	Until *string `json:"until,omitempty"`
	// A split's key range.
	keyRange
}

// The column types an incremental read can order by.
var cursorTypes = map[uint32]bool{
	pgtype.Int2OID: true, pgtype.Int4OID: true, pgtype.Int8OID: true, pgtype.NumericOID: true, pgtype.DateOID: true,
	pgtype.TimestampOID: true, pgtype.TimestamptzOID: true, pgtype.TextOID: true, pgtype.VarcharOID: true,
}

func (s *Source) Read(ctx context.Context, req source.ReadRequest, out source.Emitter) error {
	limit := min(max(req.Lanes, 1), s.cfg.MaxConnections)
	conns := newConnPool(s.conn, limit)
	defer conns.closeIdle(ctx)
	conn, err := conns.get(ctx)
	if err != nil {
		return err
	}
	tables, err := s.tables(ctx, conn)
	conns.put(ctx, conn)
	if err != nil {
		return err
	}
	var cdc, rest []source.ConfiguredStream
	for _, cs := range req.Streams {
		switch {
		case !hasTable(tables, cs.Name):
			return fmt.Errorf("postgres: unknown stream %q", cs.Name)
		case cs.SyncMode == source.CDC:
			cdc = append(cdc, cs)
		default:
			rest = append(rest, cs)
		}
	}
	readRest := func(ctx context.Context, lanes int) error {
		return source.ReadSplits(ctx, source.ReadRequest{Streams: rest, Lanes: lanes}, out, func(ctx context.Context, cs source.ConfiguredStream, sp source.Split, e source.SplitEmitter) error {
			return s.readSplit(ctx, conns, tables, cs, sp, e)
		})
	}
	var readCDC func(context.Context) error
	if len(cdc) > 0 {
		readCDC = func(ctx context.Context) error { return s.readCDC(ctx, conns, req, cdc, tables, out) }
	}
	return keysplit.ReadWithCDC(ctx, limit, readRest, readCDC)
}

// undeclared fails, retryably, on a column of t the run didn't declare, as
// one added since its Discover: without a declared type, a value sent as
// text would land as text. The next attempt declares it. No columns: the
// request doesn't say.
func undeclared(t table, columns []string) error {
	if len(columns) == 0 {
		return nil
	}
	for _, c := range t.cols {
		if !slices.Contains(columns, c.name) {
			return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_TRANSIENT, fmt.Errorf("postgres: %s has a new column %q; the read starts again to declare it", t.name, c.name))
		}
	}
	return nil
}

// retyped fails, retryably, on a column of t declared as another type than
// the run declared it, as an ALTER COLUMN ... TYPE since its Discover leaves
// it: its values would be read as the type the run declared, so a bytea
// changed to text would land as other bytes. The next attempt declares the
// new type. Nil declared: the request doesn't say.
func retyped(t table, declared *arrow.Schema) error {
	if declared == nil {
		return nil
	}
	b, err := newBatcher(memory.DefaultAllocator, t.cols)
	if err != nil {
		return fmt.Errorf("postgres: %s: %w", t.name, err)
	}
	b.release()
	changed, err := source.ChangedTypes(declared, b.declared)
	if err != nil {
		return fmt.Errorf("postgres: %s's declared types: %w", t.name, err)
	}
	if len(changed) > 0 {
		return sdk.WithCode(protocolv1.ErrorCode_ERROR_CODE_TRANSIENT, fmt.Errorf("postgres: %s's column %q changed type since the run declared it; the read starts again to declare it", t.name, changed[0]))
	}
	return nil
}

// readSplit reads one split of a table read in full or incrementally, on a
// connection of its own.
func (s *Source) readSplit(ctx context.Context, conns *connPool, tables []table, cs source.ConfiguredStream, sp source.Split, out source.SplitEmitter) error {
	var st sourceState
	if sp.State != nil {
		if err := json.Unmarshal(sp.State, &st); err != nil {
			return fmt.Errorf("postgres: %s state: %w", cs.Name, err)
		}
	}
	t := tables[slices.IndexFunc(tables, func(t table) bool { return t.name == cs.Name })]
	if err := undeclared(t, cs.Columns); err != nil {
		return err
	}
	if err := retyped(t, cs.Schema); err != nil {
		return err
	}
	if err := sameOrder(t, st); err != nil {
		return err
	}
	conn, err := conns.get(ctx)
	if err != nil {
		return err
	}
	defer conns.put(ctx, conn)
	if cs.SyncMode == source.Incremental {
		return s.readIncremental(ctx, conn, t, sp, cs.Cursor, st, out)
	}
	return s.readTable(ctx, conn, t, sp.ID, st, out)
}

func (s *Source) readTable(ctx context.Context, conn *pgx.Conn, t table, id string, st sourceState, out source.SplitEmitter) error {
	b, err := newBatcher(memory.DefaultAllocator, t.cols)
	if err != nil {
		return fmt.Errorf("postgres: %s: %w", t.name, err)
	}
	defer b.release()
	ident := pgx.Identifier{s.cfg.Schema, t.name}.Sanitize()
	cols := make([]string, len(t.cols))
	for i, c := range t.cols {
		cols[i] = pgx.Identifier{c.name}.Sanitize()
	}
	list := strings.Join(cols, ", ")

	if len(t.order) == 0 {
		if !st.Done {
			if _, _, err := s.query(ctx, conn, b, t.name, "SELECT "+list+" FROM "+ident, nil, 0, out); err != nil {
				return err
			}
			if err := resume(out, sourceState{Done: true}); err != nil {
				return err
			}
		}
		return out.Complete(nil)
	}

	key := make([]string, len(t.order))
	keyText := make([]string, len(t.order))
	for i, k := range t.order {
		key[i] = cols[k]
		keyText[i] = cols[k] + "::text AS _openetl_key_" + strconv.Itoa(i)
	}
	head := "SELECT " + list + ", " + strings.Join(keyText, ", ") + " FROM " + ident
	tail := " ORDER BY " + strings.Join(key, ", ") + " LIMIT " + strconv.Itoa(s.cfg.ChunkRows)
	for _, after := range [][]string{st.After} {
		if after != nil && len(after) != len(t.order) {
			return fmt.Errorf("postgres: %s state has %d key columns, the read has %d", t.name, len(after), len(t.order))
		}
	}
	if st.Done {
		// A read from before the table had a read order, which ended.
		return out.Complete(nil)
	}
	st = sourceState{After: st.After, Key: t.orderKey(), keyRange: st.keyRange}
	reading := s.Start(t.name, id, true)
	defer s.End(t.name, id)
	for {
		var args []string
		arg := func(v string) string {
			args = append(args, v)
			return "$" + strconv.Itoa(len(args))
		}
		where := st.where(key[0], arg)
		if st.After != nil {
			where = append(where, afterKey(key, st.After, arg))
		}
		sql := head
		if len(where) > 0 {
			sql += " WHERE " + strings.Join(where, " AND ")
		}
		n, last, err := s.query(ctx, conn, b, t.name, sql+tail, args, len(t.order), out)
		if err != nil {
			return err
		}
		if n > 0 {
			st.After = last
		}
		ended := n < s.cfg.ChunkRows
		added, err := s.resplit(ctx, conn, t, reading, &st, ended, st.position(), false)
		if err != nil {
			return err
		}
		if err := resume(out, st, added...); err != nil {
			return err
		}
		if ended {
			return out.Complete(nil)
		}
	}
}

// afterKey says a row is after a position in the order of key.
func afterKey(key, after []string, arg func(string) string) string {
	return compareKey(key, ">", after, arg)
}

func compareKey(key []string, op string, at []string, arg func(string) string) string {
	params := make([]string, len(at))
	for i, v := range at {
		params[i] = arg(v)
	}
	return "(" + strings.Join(key, ", ") + ") " + op + " (" + strings.Join(params, ", ") + ")"
}

// incrementalEnd is where an incremental read given an until or a
// complete_at ends: a resume point's or a completion's state this source
// sent before. Zero: where the read would end.
type incrementalEnd struct {
	// The state given; nil if none was.
	state []byte
	// It's an until: the read emits no row past after, the until's
	// position, nil before the first row unless done, then a resume point
	// with state.
	until bool
	after []string
	// The until is of a read without a read order that had read its rows:
	// it holds after every row up to ceiling.
	done bool
	// The highest cursor value the read that sent state went up to, which
	// a completion's floor is; nil if it found none.
	ceiling *string
}

// endOf is where a read of t's split sp ends. An until's position holds
// only in the order it was read in, as a state's does.
func endOf(t table, sp source.Split) (incrementalEnd, error) {
	e := incrementalEnd{state: sp.CompleteAt}
	if sp.Until != nil {
		e = incrementalEnd{state: sp.Until, until: true}
	}
	if e.state == nil {
		return e, nil
	}
	var at sourceState
	if err := json.Unmarshal(e.state, &at); err != nil {
		return e, fmt.Errorf("postgres: where %s ends: %w", t.name, err)
	}
	if !e.until {
		e.ceiling = at.Since
		return e, nil
	}
	e.after, e.ceiling, e.done = at.After, at.Until, at.Done
	return e, sameOrder(t, at)
}

// reached emits what a read that has reached e emits: the until's resume
// point, then a completion with its state.
func (e incrementalEnd) reached(out source.SplitEmitter) error {
	if e.until {
		if err := out.ResumePoint(e.state); err != nil {
			return err
		}
	}
	return out.Complete(e.state)
}

// readIncremental reads the rows whose cursor is from the state's floor up
// to the cursor's highest value when the read started, in (cursor, key)
// order. It completes with that value as the next read's floor, so the rows
// that hold it are read again then. Rows with a NULL cursor aren't read.
// Given an until or a complete_at (incrementalEnd), the read goes up to the
// highest value of the read that sent it instead, stops at an until's
// position, and completes with the state given.
func (s *Source) readIncremental(ctx context.Context, conn *pgx.Conn, t table, sp source.Split, cursor string, st sourceState, out source.SplitEmitter) error {
	ci, err := cursorColumn(t, cursor)
	if err != nil {
		return err
	}
	stop, err := endOf(t, sp)
	if err != nil {
		return err
	}
	b, err := newBatcher(memory.DefaultAllocator, t.cols)
	if err != nil {
		return fmt.Errorf("postgres: %s: %w", t.name, err)
	}
	defer b.release()
	ident := pgx.Identifier{s.cfg.Schema, t.name}.Sanitize()
	cols := make([]string, len(t.cols))
	for i, c := range t.cols {
		cols[i] = pgx.Identifier{c.name}.Sanitize()
	}
	end := func() error {
		if stop.state != nil {
			return stop.reached(out)
		}
		return complete(out, sourceState{Since: st.Until})
	}
	only, where := "", ""
	if f := finite(t.cols[ci], cols[ci]); f != "" {
		only, where = " AND "+f, " WHERE "+f
		// A floor is a value the read took, never NaN or infinity, which
		// are above every value it takes.
		if st.Since != nil && (*st.Since == "NaN" || strings.EqualFold(*st.Since, "infinity")) {
			return positionLost("postgres: %s's state has its floor at %s, above every value an incremental read takes; read the stream again from the start", t.name, *st.Since)
		}
	}
	if st.Until == nil {
		until := stop.ceiling
		if stop.state == nil {
			if err := conn.QueryRow(ctx, "SELECT max("+cols[ci]+")::text FROM "+ident+where).Scan(&until); err != nil {
				return classify(fmt.Errorf("postgres: read %s: %w", t.name, err))
			}
		}
		if until == nil {
			if stop.state != nil {
				return end()
			}
			return complete(out, sourceState{Since: st.Since})
		}
		st = sourceState{Since: st.Since, Until: until}
	}
	var args []string
	arg := func(v string) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	bounds := func() string {
		args = args[:0]
		w := cols[ci] + " <= " + arg(*st.Until) + only
		if st.Since != nil {
			w += " AND " + cols[ci] + " >= " + arg(*st.Since)
		}
		return w
	}
	list := strings.Join(cols, ", ")

	if len(t.order) == 0 {
		if !st.Done {
			if _, _, err := s.query(ctx, conn, b, t.name, "SELECT "+list+" FROM "+ident+" WHERE "+bounds(), args, 0, out); err != nil {
				return err
			}
			st.Done = true
			if err := resume(out, st); err != nil {
				return err
			}
		}
		return end()
	}

	order := []string{cols[ci]}
	for _, k := range t.order {
		if k != ci {
			order = append(order, cols[k])
		}
	}
	text := make([]string, len(order))
	for i, c := range order {
		text[i] = c + "::text AS _openetl_key_" + strconv.Itoa(i)
	}
	head := "SELECT " + list + ", " + strings.Join(text, ", ") + " FROM " + ident + " WHERE "
	tail := " ORDER BY " + strings.Join(order, ", ") + " LIMIT " + strconv.Itoa(s.cfg.ChunkRows)
	for _, after := range [][]string{st.After, stop.after} {
		if after != nil && len(after) != len(order) {
			return fmt.Errorf("postgres: %s state has %d cursor and key columns, the read has %d", t.name, len(after), len(order))
		}
	}
	if st.Done {
		return complete(out, sourceState{Since: st.Until})
	}
	if stop.until && stop.after == nil && !stop.done {
		return end()
	}
	st.Key = t.orderKey()
	first := pgx.Identifier{t.cols[t.order[0]].name}.Sanitize()
	reading := s.Start(t.name, sp.ID, true)
	defer s.End(t.name, sp.ID)
	for {
		where := []string{bounds()}
		where = append(where, st.where(first, arg)...)
		if st.After != nil {
			where = append(where, afterKey(order, st.After, arg))
		}
		if stop.after != nil {
			where = append(where, compareKey(order, "<=", stop.after, arg))
		}
		n, last, err := s.query(ctx, conn, b, t.name, head+strings.Join(where, " AND ")+tail, args, len(order), out)
		if err != nil {
			return err
		}
		if n > 0 {
			st.After = last
		}
		ended := n < s.cfg.ChunkRows || stop.after != nil && slices.Equal(st.After, stop.after)
		// The position follows the key only where the cursor is its first
		// column.
		var pos *string
		if t.order[0] == ci {
			pos = st.position()
		}
		added, err := s.resplit(ctx, conn, t, reading, &st, ended, pos, true)
		if err != nil {
			return err
		}
		if err := resume(out, st, added...); err != nil {
			return err
		}
		if ended {
			return end()
		}
	}
}

// finite is the condition that col, a cursor of type c, holds neither NaN
// nor an infinity, which sort above or below every value and would hold a
// read's floor there; "" for a type without them. A numeric's v - v is 0
// only where v is finite, on every version, where 'Infinity' isn't a
// numeric before Postgres 14.
func finite(c sourceColumn, col string) string {
	switch c.oid {
	case pgtype.NumericOID:
		return col + " - " + col + " = 0"
	case pgtype.DateOID, pgtype.TimestampOID, pgtype.TimestamptzOID:
		return "isfinite(" + col + ")"
	}
	return ""
}

// cursorColumn is the index of a table's column that an incremental read can
// order by.
func cursorColumn(t table, cursor string) (int, error) {
	ci := slices.IndexFunc(t.cols, func(c sourceColumn) bool { return c.name == cursor })
	switch {
	case cursor == "":
		return 0, configInvalid("postgres: %s is read incrementally, which needs a cursor column", t.name)
	case ci < 0:
		return 0, configInvalid("postgres: %s has no column %q for a cursor", t.name, cursor)
	case !cursorTypes[t.cols[ci].oid]:
		return 0, configInvalid("postgres: %s.%s can't be a cursor: that takes an integer, numeric, date, timestamp, timestamptz, text or varchar column", t.name, cursor)
	}
	return ci, nil
}

func complete(out source.SplitEmitter, next sourceState) error {
	b, err := json.Marshal(next)
	if err != nil {
		return err
	}
	return out.Complete(b)
}

// query runs sql and emits its rows. The last keyCols result columns are the
// key as text; query returns the last row's. Every row is emitted before it
// returns.
func (s *Source) query(ctx context.Context, conn *pgx.Conn, b *batcher, stream, sql string, args []string, keyCols int, out source.SplitEmitter) (int, []string, error) {
	params := make([][]byte, len(args))
	for i, a := range args {
		params[i] = []byte(a)
	}
	formats := make([]int16, 0, len(b.cols)+keyCols)
	for _, c := range b.cols {
		formats = append(formats, c.format)
	}
	for range keyCols {
		formats = append(formats, pgx.TextFormatCode)
	}
	rr := conn.PgConn().ExecParams(ctx, sql, params, nil, nil, formats)
	n := 0
	var last []string
	var err error
	for rr.NextRow() {
		vals := rr.Values()
		if text := b.past(vals[:len(b.cols)]); text != nil {
			err = b.alone(vals[:len(b.cols)], text, out)
		} else {
			err = b.add(vals[:len(b.cols)])
		}
		if err != nil {
			break
		}
		n++
		if b.bytes >= s.cfg.BatchBytes {
			if err = b.flush(out); err != nil {
				break
			}
		}
		if keyCols > 0 {
			last = last[:0]
			for _, v := range vals[len(b.cols):] {
				last = append(last, string(v))
			}
		}
	}
	if _, cerr := rr.Close(); err == nil && cerr != nil {
		err = fmt.Errorf("postgres: read %s: %w", stream, cerr)
	}
	if err == nil {
		err = b.flush(out)
	}
	return n, last, err
}

func resume(out source.SplitEmitter, st sourceState, added ...source.Split) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return out.ResumePoint(b, added...)
}

// batcher builds one table's Arrow batches.
type batcher struct {
	mem    memory.Allocator
	schema *arrow.Schema
	// schema with each column's logical type.
	declared *arrow.Schema
	cols     []*colBuilder
	// Columns whose values can be past what their builder's type holds.
	checked []int
	rows    int
	bytes   int
}

func newBatcher(mem memory.Allocator, cols []sourceColumn) (*batcher, error) {
	b := &batcher{mem: mem}
	fields := make([]arrow.Field, len(cols))
	declared := make([]arrow.Field, len(cols))
	for i, c := range cols {
		cb, err := newColBuilder(mem, c)
		if err != nil {
			b.release()
			return nil, err
		}
		b.cols = append(b.cols, cb)
		if cb.past != nil {
			b.checked = append(b.checked, i)
		}
		fields[i] = arrow.Field{Name: c.name, Type: cb.b.Type(), Nullable: true}
		declared[i] = fields[i]
		if cb.declared != nil {
			declared[i].Type = cb.declared
		}
	}
	b.schema = arrow.NewSchema(fields, nil)
	b.declared = arrow.NewSchema(declared, nil)
	return b, nil
}

func (b *batcher) add(vals [][]byte) error {
	for i, c := range b.cols {
		v := vals[i]
		if v == nil {
			c.b.AppendNull()
			continue
		}
		if err := c.add(v); err != nil {
			return fmt.Errorf("postgres: column %q: %w", b.schema.Field(i).Name, err)
		}
		b.bytes += len(v)
	}
	b.rows++
	return nil
}

// past returns the row's values that their columns' types can't hold, as
// text by column, or nil.
func (b *batcher) past(vals [][]byte) map[int]string {
	var text map[int]string
	for _, i := range b.checked {
		if s, ok := b.cols[i].past(vals[i]); ok {
			if text == nil {
				text = map[int]string{}
			}
			text[i] = s
		}
	}
	return text
}

// alone emits a row in a batch of its own, with text in place of the values
// its columns' types can't hold. The engine parses the text as the declared
// type and quarantines the row.
func (b *batcher) alone(vals [][]byte, text map[int]string, out source.SplitEmitter) error {
	if err := b.flush(out); err != nil {
		return err
	}
	vals = slices.Clone(vals)
	for i := range text {
		vals[i] = nil
	}
	if err := b.add(vals); err != nil {
		return err
	}
	return b.emit(text, out)
}

func (b *batcher) flush(out source.SplitEmitter) error {
	return b.emit(nil, out)
}

// emit sends the rows built so far, with the columns in text replaced by
// strings (one-row batches only).
func (b *batcher) emit(text map[int]string, out source.SplitEmitter) error {
	if b.rows == 0 {
		return nil
	}
	schema := b.schema
	arrs := make([]arrow.Array, len(b.cols))
	for i, c := range b.cols {
		arrs[i] = c.b.NewArray()
	}
	if text != nil {
		fields := slices.Clone(schema.Fields())
		for i, s := range text {
			sb := array.NewStringBuilder(b.mem)
			sb.Append(s)
			arrs[i].Release()
			arrs[i] = sb.NewArray()
			sb.Release()
			fields[i].Type = arrow.BinaryTypes.String
		}
		schema = arrow.NewSchema(fields, nil)
	}
	rec := array.NewRecordBatch(schema, arrs, int64(b.rows))
	for _, a := range arrs {
		a.Release()
	}
	b.rows, b.bytes = 0, 0
	if err := out.Records(rec); err != nil {
		rec.Release()
		return err
	}
	return nil
}

func (b *batcher) release() {
	for _, c := range b.cols {
		c.b.Release()
	}
}
