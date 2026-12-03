package objstore

import (
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/extensions"

	"github.com/openetl-io/openetl-connectors/records"
)

// Schema records keep each type's name, so a name never changes: these are
// the names records hold.
func TestTypeNames(t *testing.T) {
	ts := func(u arrow.TimeUnit, tz string) arrow.DataType { return &arrow.TimestampType{Unit: u, TimeZone: tz} }
	json, err := extensions.NewJSONType(arrow.BinaryTypes.String)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		t    arrow.DataType
		want string
	}{
		{arrow.Null, "null"},
		{arrow.FixedWidthTypes.Boolean, "bool"},
		{arrow.PrimitiveTypes.Int8, "int8"},
		{arrow.PrimitiveTypes.Int16, "int16"},
		{arrow.PrimitiveTypes.Int32, "int32"},
		{arrow.PrimitiveTypes.Int64, "int64"},
		{arrow.PrimitiveTypes.Uint8, "uint8"},
		{arrow.PrimitiveTypes.Uint16, "uint16"},
		{arrow.PrimitiveTypes.Uint32, "uint32"},
		{arrow.PrimitiveTypes.Uint64, "uint64"},
		{arrow.FixedWidthTypes.Float16, "float16"},
		{arrow.PrimitiveTypes.Float32, "float32"},
		{arrow.PrimitiveTypes.Float64, "float64"},
		{arrow.BinaryTypes.String, "utf8"},
		{arrow.BinaryTypes.LargeString, "large_utf8"},
		{arrow.BinaryTypes.StringView, "string_view"},
		{arrow.BinaryTypes.Binary, "binary"},
		{arrow.BinaryTypes.LargeBinary, "large_binary"},
		{arrow.BinaryTypes.BinaryView, "binary_view"},
		{&arrow.FixedSizeBinaryType{ByteWidth: 16}, "fixed_size_binary[16]"},
		{arrow.FixedWidthTypes.Date32, "date32"},
		{arrow.FixedWidthTypes.Date64, "date64"},
		{arrow.FixedWidthTypes.Time32s, "time32[s]"},
		{arrow.FixedWidthTypes.Time32ms, "time32[ms]"},
		{arrow.FixedWidthTypes.Time64us, "time64[us]"},
		{arrow.FixedWidthTypes.Time64ns, "time64[ns]"},
		{ts(arrow.Second, ""), "timestamp[s]"},
		{ts(arrow.Millisecond, ""), "timestamp[ms]"},
		{ts(arrow.Microsecond, ""), "timestamp[us]"},
		{ts(arrow.Nanosecond, ""), "timestamp[ns]"},
		{ts(arrow.Microsecond, "UTC"), "timestamp[us, tz=UTC]"},
		{ts(arrow.Nanosecond, "Europe/Paris"), "timestamp[ns, tz=Europe/Paris]"},
		{arrow.FixedWidthTypes.Duration_s, "duration[s]"},
		{arrow.FixedWidthTypes.Duration_ms, "duration[ms]"},
		{arrow.FixedWidthTypes.Duration_us, "duration[us]"},
		{arrow.FixedWidthTypes.Duration_ns, "duration[ns]"},
		{&arrow.Decimal32Type{Precision: 9, Scale: 2}, "decimal32(9, 2)"},
		{&arrow.Decimal64Type{Precision: 18, Scale: 3}, "decimal64(18, 3)"},
		{&arrow.Decimal128Type{Precision: 38, Scale: 9}, "decimal(38, 9)"},
		{&arrow.Decimal256Type{Precision: 76, Scale: 0}, "decimal256(76, 0)"},
		{arrow.FixedWidthTypes.MonthInterval, "month_interval"},
		{arrow.FixedWidthTypes.DayTimeInterval, "day_time_interval"},
		{arrow.FixedWidthTypes.MonthDayNanoInterval, "struct<months: int32, days: int32, nanoseconds: int64>"},
		{arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true}, arrow.Field{Name: "b c", Type: arrow.BinaryTypes.String}), "struct<a: int64, b c: utf8>"},
		{arrow.StructOf(), "struct<>"},
		{arrow.ListOf(arrow.PrimitiveTypes.Int64), "list<int64>"},
		{arrow.ListOfNonNullable(arrow.PrimitiveTypes.Int64), "list<int64>"},
		{arrow.LargeListOf(arrow.BinaryTypes.String), "list<utf8>"},
		{arrow.FixedSizeListOf(3, arrow.PrimitiveTypes.Float32), "list<float32>"},
		{arrow.ListViewOf(arrow.PrimitiveTypes.Int32), "list<int32>"},
		{arrow.LargeListViewOf(arrow.PrimitiveTypes.Int32), "list<int32>"},
		{arrow.ListOf(arrow.FixedWidthTypes.MonthDayNanoInterval), "list<struct<months: int32, days: int32, nanoseconds: int64>>"},
		{arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64), "list<struct<key: utf8, value: int64>>"},
		{&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}, "dictionary<values=utf8, indices=int32, ordered=false>"},
		{arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String), "run_end_encoded<run_ends: int32, values: utf8>"},
		{extensions.NewUUIDType(), "extension<arrow.uuid>"},
		{&extensions.Bool8Type{}, "extension<arrow.bool8>"},
		{json, "extension<arrow.json[storage_type=utf8]>"},
	} {
		got, err := typeName(records.WithoutIntervals(c.t))
		if err != nil || got != c.want {
			t.Errorf("%s: %q, %v, want %q", c.t, got, err, c.want)
		}
	}
	union := arrow.SparseUnionOf([]arrow.Field{{Name: "i", Type: arrow.PrimitiveTypes.Int32}}, []arrow.UnionTypeCode{0})
	if got, err := typeName(arrow.StructOf(arrow.Field{Name: "u", Type: union})); err == nil {
		t.Errorf("a union is %q", got)
	}
}

// A schema record of a later format, which a newer version wrote, or with
// none, which the destination didn't write, is refused.
func TestSchemaRecordFormats(t *testing.T) {
	for data, want := range map[string]string{
		`{"format":1,"columns":[{"name":"c","type":"int64"}]}`: "",
		`{"format":2,"columns":[]}`:                            "in format 2, which a newer version of the connector writes",
		`{"columns":[{"name":"c","type":"int64"}]}`:            "has no format",
		`{"format":1,"columns":[],"later":true}`:               "",
	} {
		rec, err := decodeSchema("k", []byte(data))
		switch {
		case want == "" && err != nil:
			t.Errorf("%s: %v", data, err)
		case want != "" && (err == nil || !strings.Contains(err.Error(), want)):
			t.Errorf("%s: %v, want an error saying %q", data, err, want)
		case want == "" && rec.Format != schemaFormat:
			t.Errorf("%s: %+v", data, rec)
		}
	}
}
