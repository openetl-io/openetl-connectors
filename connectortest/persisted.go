package connectortest

import (
	"encoding"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// Persisted checks a value a connector persists as JSON, a state or a
// committable, against want, its JSON as released versions write it: every
// field of every struct in v is set and named by a json tag of its own, so
// that renaming a Go field changes nothing; v marshals to want; and want,
// with a field v's type doesn't have, as a later version may add, reads
// back as v. A type that marshals itself is checked as a whole.
func Persisted(t *testing.T, v any, want string) {
	t.Helper()
	for _, p := range unsetFields(v) {
		t.Error(p)
	}
	got, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("%T: %v", v, err)
	}
	if string(got) != want {
		t.Errorf("%T marshals to\n%s\nwant\n%s", v, got, want)
	}
	if !strings.HasPrefix(want, "{") {
		return
	}
	later := `{"aFieldOfALaterVersion":{"x":[1,"y"]},` + want[1:]
	back := reflect.New(reflect.TypeOf(v))
	if err := json.Unmarshal([]byte(later), back.Interface()); err != nil {
		t.Errorf("%T doesn't read %s: %v", v, later, err)
		return
	}
	again, err := json.Marshal(back.Elem().Interface())
	if err != nil {
		t.Fatalf("%T: %v", v, err)
	}
	if string(again) != want {
		t.Errorf("%T reads %s back as\n%s", v, later, again)
	}
}

var (
	jsonMarshaler = reflect.TypeFor[json.Marshaler]()
	textMarshaler = reflect.TypeFor[encoding.TextMarshaler]()
)

func marshalsItself(t reflect.Type) bool {
	for _, m := range []reflect.Type{jsonMarshaler, textMarshaler} {
		if t.Implements(m) || reflect.PointerTo(t).Implements(m) {
			return true
		}
	}
	return false
}

// unsetFields says where v, or a field, element or value in it, is its
// type's zero, and which struct fields that JSON writes have no json tag.
func unsetFields(v any) []string {
	var out []string
	var walk func(v reflect.Value, path string)
	walk = func(v reflect.Value, path string) {
		if !v.IsValid() || v.IsZero() {
			out = append(out, path+" is unset: the test of a persisted value sets every field")
			return
		}
		if marshalsItself(v.Type()) {
			return
		}
		switch v.Kind() {
		case reflect.Pointer, reflect.Interface:
			walk(v.Elem(), path)
		case reflect.Slice, reflect.Array:
			for i := range v.Len() {
				walk(v.Index(i), path+"["+strconv.Itoa(i)+"]")
			}
		case reflect.Map:
			iter := v.MapRange()
			for iter.Next() {
				walk(iter.Value(), path+"["+fmt.Sprint(iter.Key().Interface())+"]")
			}
		case reflect.Struct:
			for i := range v.NumField() {
				f := v.Type().Field(i)
				tag := f.Tag.Get("json")
				name, _, _ := strings.Cut(tag, ",")
				switch {
				case tag == "-":
				case f.Anonymous && tag == "" && f.Type.Kind() == reflect.Struct:
					// Embedded: JSON writes its fields as this struct's.
					walk(v.Field(i), path)
				case !f.IsExported():
				case name == "":
					out = append(out, path+"."+f.Name+" has no json tag naming it")
				default:
					walk(v.Field(i), path+"."+f.Name)
				}
			}
		}
	}
	walk(reflect.ValueOf(v), reflect.TypeOf(v).String())
	return out
}
