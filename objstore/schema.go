package objstore

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"gocloud.dev/blob"
	"gocloud.dev/gcerrors"

	"github.com/openetl-io/openetl/sdk/go/destination"

	"github.com/openetl-io/openetl-connectors/records"
)

var _ destination.SchemaApplier = (*writer)(nil)

// schemaFormat is the format of the schema records the destination writes.
// A record of a later format is one a newer version of the connector wrote,
// which this one refuses to read.
const schemaFormat = 1

// schemaRecord is a table's columns and their types, as its files have them,
// each type spelled by typeName.
type schemaRecord struct {
	Format  int            `json:"format"`
	Columns []schemaColumn `json:"columns"`
}

type schemaColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// schemaKey is where a table's schema record is: no file says what the
// table's columns are, and readers take one type a column. Beside it under
// reserved are the pipelines' directories, named by their IDs, which are
// UUIDs, so none is schemas.
func schemaKey(table string) string { return reserved + "/schemas/" + table + ".json" }

// decodeSchema is the schema record data, read from key.
func decodeSchema(key string, data []byte) (schemaRecord, error) {
	var rec schemaRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return rec, fmt.Errorf("objstore: %s: %w", key, err)
	}
	switch {
	case rec.Format > schemaFormat:
		return rec, fmt.Errorf("objstore: %s is in format %d, which a newer version of the connector writes; this one reads format %d", key, rec.Format, schemaFormat)
	case rec.Format < schemaFormat:
		return rec, fmt.Errorf("objstore: %s has no format, so the destination didn't write it; remove it, and the destination records the table's columns again", key)
	}
	return rec, nil
}

// ApplySchema records each table's columns, adding new ones, and changes a
// column's type only where the stream allows type changes. Otherwise it
// refuses the change: a person takes it by removing the record, as the
// refusal says.
func (w *writer) ApplySchema(ctx context.Context, streams []destination.StreamSchema) (out destination.SchemaApplied, err error) {
	defer func() { err = w.d.store.classify(err) }()
	for _, s := range streams {
		allow := slices.ContainsFunc(w.cfg.Streams, func(c destination.Stream) bool { return c.Name == s.Name && c.AllowTypeChanges })
		table := w.tableOf(s.Schema, s.Name)
		key := schemaKey(table)
		rec := schemaRecord{Format: schemaFormat}
		b, err := w.b.ReadAll(ctx, key)
		switch {
		case gcerrors.Code(err) == gcerrors.NotFound:
		case err != nil:
			return out, fmt.Errorf("objstore: read %s: %w", key, err)
		default:
			if rec, err = decodeSchema(key, b); err != nil {
				return out, err
			}
		}
		have := map[string]string{}
		for _, c := range rec.Columns {
			have[c.Name] = c.Type
		}
		changed := false
		for _, f := range s.Schema.Fields() {
			typ, err := typeName(records.WithoutIntervals(f.Type))
			if err != nil {
				return out, fmt.Errorf("objstore: stream %q's column %q: %w", s.Name, f.Name, err)
			}
			was, ok := have[f.Name]
			switch {
			case !ok:
				rec.Columns = append(rec.Columns, schemaColumn{Name: f.Name, Type: typ})
				have[f.Name], changed = typ, true
			case was == typ:
			case allow:
				rec.Columns[slices.IndexFunc(rec.Columns, func(c schemaColumn) bool { return c.Name == f.Name })].Type = typ
				have[f.Name], changed = typ, true
			default:
				out.Refused = append(out.Refused, destination.RefusedColumn{
					Stream: s.Name, Column: f.Name, FromType: was, ToType: typ,
					Reason: "it doesn't change a column's type, which its files' readers take one of, unless the pipeline's typeChanges allows it",
					Fix:    "remove " + w.d.store.location(key) + ", which records " + table + "'s columns",
				})
			}
		}
		if !changed {
			continue
		}
		b, err = json.Marshal(rec)
		if err != nil {
			return out, err
		}
		if err := w.b.WriteAll(ctx, key, b, w.d.store.writeOptions(w.b, blob.WriterOptions{ContentType: "application/json"}, nil)); err != nil {
			return out, fmt.Errorf("objstore: write %s: %w", key, err)
		}
	}
	return out, nil
}

// typeName is how a schema record spells t. A struct's and a list's fields
// are spelled by name and type alone, so types that differ only in their
// fields' nullability or metadata are the same; every list-like type, a
// map's too, is a list of its elements. A type it has no spelling for is an
// error.
func typeName(t arrow.DataType) (string, error) {
	if n, ok := typeNames[t.ID()]; ok {
		return n, nil
	}
	switch t := t.(type) {
	case *arrow.StructType:
		parts := make([]string, len(t.Fields()))
		for i, f := range t.Fields() {
			n, err := typeName(f.Type)
			if err != nil {
				return "", err
			}
			parts[i] = f.Name + ": " + n
		}
		return "struct<" + strings.Join(parts, ", ") + ">", nil
	case arrow.ListLikeType:
		n, err := typeName(t.Elem())
		if err != nil {
			return "", err
		}
		return "list<" + n + ">", nil
	case *arrow.FixedSizeBinaryType:
		return "fixed_size_binary[" + strconv.Itoa(t.ByteWidth) + "]", nil
	case *arrow.Time32Type:
		return "time32[" + unitNames[t.Unit] + "]", nil
	case *arrow.Time64Type:
		return "time64[" + unitNames[t.Unit] + "]", nil
	case *arrow.DurationType:
		return "duration[" + unitNames[t.Unit] + "]", nil
	case *arrow.TimestampType:
		if t.TimeZone == "" {
			return "timestamp[" + unitNames[t.Unit] + "]", nil
		}
		return "timestamp[" + unitNames[t.Unit] + ", tz=" + t.TimeZone + "]", nil
	case *arrow.Decimal32Type:
		return decimalName("decimal32", t.Precision, t.Scale), nil
	case *arrow.Decimal64Type:
		return decimalName("decimal64", t.Precision, t.Scale), nil
	case *arrow.Decimal128Type:
		return decimalName("decimal", t.Precision, t.Scale), nil
	case *arrow.Decimal256Type:
		return decimalName("decimal256", t.Precision, t.Scale), nil
	case *arrow.DictionaryType:
		values, err := typeName(t.ValueType)
		if err != nil {
			return "", err
		}
		indices, err := typeName(t.IndexType)
		if err != nil {
			return "", err
		}
		return "dictionary<values=" + values + ", indices=" + indices + ", ordered=" + strconv.FormatBool(t.Ordered) + ">", nil
	case *arrow.RunEndEncodedType:
		ends, err := typeName(t.RunEnds())
		if err != nil {
			return "", err
		}
		values, err := typeName(t.Encoded())
		if err != nil {
			return "", err
		}
		return "run_end_encoded<run_ends: " + ends + ", values: " + values + ">", nil
	case arrow.ExtensionType:
		// UUIDs and 8-bit booleans have one storage type each.
		name := t.ExtensionName()
		if name == "arrow.uuid" || name == "arrow.bool8" {
			return "extension<" + name + ">", nil
		}
		storage, err := typeName(t.StorageType())
		if err != nil {
			return "", err
		}
		return "extension<" + name + "[storage_type=" + storage + "]>", nil
	}
	return "", fmt.Errorf("the destination has no name for the type %s", t)
}

// typeNames spells the types that have no parameters.
var typeNames = map[arrow.Type]string{
	arrow.NULL: "null", arrow.BOOL: "bool",
	arrow.INT8: "int8", arrow.INT16: "int16", arrow.INT32: "int32", arrow.INT64: "int64",
	arrow.UINT8: "uint8", arrow.UINT16: "uint16", arrow.UINT32: "uint32", arrow.UINT64: "uint64",
	arrow.FLOAT16: "float16", arrow.FLOAT32: "float32", arrow.FLOAT64: "float64",
	arrow.STRING: "utf8", arrow.LARGE_STRING: "large_utf8", arrow.STRING_VIEW: "string_view",
	arrow.BINARY: "binary", arrow.LARGE_BINARY: "large_binary", arrow.BINARY_VIEW: "binary_view",
	arrow.DATE32: "date32", arrow.DATE64: "date64",
	arrow.INTERVAL_MONTHS: "month_interval", arrow.INTERVAL_DAY_TIME: "day_time_interval", arrow.INTERVAL_MONTH_DAY_NANO: "month_day_nano_interval",
}

var unitNames = map[arrow.TimeUnit]string{arrow.Second: "s", arrow.Millisecond: "ms", arrow.Microsecond: "us", arrow.Nanosecond: "ns"}

func decimalName(kind string, precision, scale int32) string {
	return kind + "(" + strconv.Itoa(int(precision)) + ", " + strconv.Itoa(int(scale)) + ")"
}
