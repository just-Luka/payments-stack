// Package schemacheck validates a JSON document against a JSON Schema.
// It is test support: only tests import it, and no service binary
// contains it. It knows just the keywords that this project's event schemas
// use. An unknown keyword is an error, so a schema change cannot go
// unchecked without anyone noticing.
package schemacheck

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// Validate returns nil if doc satisfies schema.
func Validate(schema, doc []byte) error {
	s, err := decode(schema)
	if err != nil {
		return fmt.Errorf("schema: %w", err)
	}
	root, ok := s.(map[string]any)
	if !ok {
		return errors.New("schema: not an object")
	}
	d, err := decode(doc)
	if err != nil {
		return fmt.Errorf("document: %w", err)
	}
	return check(root, d, "$")
}

// decode keeps numbers as text, so that 1 and 1.0 can be told apart and
// large integers are not rounded.
func decode(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected data after the JSON value")
	}
	return v, nil
}

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

func check(schema map[string]any, v any, path string) error {
	// A fixed order gives the same message on every run. "type" goes first:
	// the other keywords assume it.
	keywords := slices.Sorted(maps.Keys(schema))
	if i := slices.Index(keywords, "type"); i > 0 {
		keywords = slices.Insert(slices.Delete(keywords, i, i+1), 0, "type")
	}
	for _, keyword := range keywords {
		arg := schema[keyword]
		var err error
		switch keyword {
		case "$schema", "$id", "title", "description":
			// Annotations.
		case "type":
			err = checkType(arg, v)
		case "const":
			if !reflect.DeepEqual(arg, v) {
				err = fmt.Errorf("must be %v", arg)
			}
		case "enum":
			err = checkEnum(arg, v)
		case "required":
			err = checkRequired(arg, v)
		case "properties":
			err = checkProperties(arg, v, path)
		case "items":
			err = checkItems(arg, v, path)
		case "pattern":
			err = checkPattern(arg, v)
		case "minLength", "maxLength":
			err = checkLength(keyword, arg, v)
		case "minimum", "maximum":
			err = checkBound(keyword, arg, v)
		case "format":
			err = checkFormat(arg, v)
		default:
			err = fmt.Errorf("schema keyword %q is not supported by this checker", keyword)
		}
		var nested *pathError
		if errors.As(err, &nested) {
			return err // already carries the path of a nested value
		}
		if err != nil {
			return &pathError{path: path, err: err}
		}
	}
	return nil
}

// pathError says where in the document a check failed.
type pathError struct {
	path string
	err  error
}

func (e *pathError) Error() string { return e.path + ": " + e.err.Error() }

func (e *pathError) Unwrap() error { return e.err }

func intArg(keyword string, arg any) (int64, error) {
	n, ok := arg.(json.Number)
	if !ok {
		return 0, fmt.Errorf("schema %s is not a number", keyword)
	}
	limit, err := n.Int64()
	if err != nil {
		return 0, fmt.Errorf("schema %s: %w", keyword, err)
	}
	return limit, nil
}

func checkType(arg, v any) error {
	want, _ := arg.(string)
	ok := false
	switch want {
	case "object":
		_, ok = v.(map[string]any)
	case "array":
		_, ok = v.([]any)
	case "string":
		_, ok = v.(string)
	case "integer":
		n, isNumber := v.(json.Number)
		ok = isNumber && !strings.ContainsAny(n.String(), ".eE")
	default:
		return fmt.Errorf("schema type %v is not supported by this checker", arg)
	}
	if !ok {
		return fmt.Errorf("must be of type %s", want)
	}
	return nil
}

func checkEnum(arg, v any) error {
	options, _ := arg.([]any)
	for _, option := range options {
		if reflect.DeepEqual(option, v) {
			return nil
		}
	}
	return fmt.Errorf("must be one of %v", options)
}

func checkRequired(arg, v any) error {
	object, ok := v.(map[string]any)
	if !ok {
		return nil // "required" only applies to objects
	}
	names, _ := arg.([]any)
	for _, name := range names {
		if _, present := object[fmt.Sprint(name)]; !present {
			return fmt.Errorf("required property %q is missing", name)
		}
	}
	return nil
}

func checkProperties(arg, v any, path string) error {
	object, ok := v.(map[string]any)
	if !ok {
		return nil
	}
	properties, _ := arg.(map[string]any)
	for name, sub := range properties {
		value, present := object[name]
		if !present {
			continue
		}
		subSchema, ok := sub.(map[string]any)
		if !ok {
			return fmt.Errorf("schema of property %q is not an object", name)
		}
		if err := check(subSchema, value, path+"."+name); err != nil {
			return err
		}
	}
	return nil
}

func checkItems(arg, v any, path string) error {
	items, ok := v.([]any)
	if !ok {
		return nil
	}
	subSchema, ok := arg.(map[string]any)
	if !ok {
		return errors.New("schema of items is not an object")
	}
	for i, item := range items {
		if err := check(subSchema, item, fmt.Sprintf("%s[%d]", path, i)); err != nil {
			return err
		}
	}
	return nil
}

func checkPattern(arg, v any) error {
	s, ok := v.(string)
	if !ok {
		return nil
	}
	re, err := regexp.Compile(fmt.Sprint(arg))
	if err != nil {
		return fmt.Errorf("schema pattern: %w", err)
	}
	if !re.MatchString(s) {
		return fmt.Errorf("must match %v", arg)
	}
	return nil
}

func checkLength(keyword string, arg, v any) error {
	s, ok := v.(string)
	if !ok {
		return nil
	}
	limit, err := intArg(keyword, arg)
	if err != nil {
		return err
	}
	n := int64(utf8.RuneCountInString(s))
	if keyword == "minLength" && n < limit {
		return fmt.Errorf("must have at least %d characters", limit)
	}
	if keyword == "maxLength" && n > limit {
		return fmt.Errorf("must have at most %d characters", limit)
	}
	return nil
}

func checkBound(keyword string, arg, v any) error {
	n, ok := v.(json.Number)
	if !ok {
		return nil
	}
	limit, err := intArg(keyword, arg)
	if err != nil {
		return err
	}
	value, err := n.Int64()
	if err != nil {
		return fmt.Errorf("not an integer that fits 64 bits: %w", err)
	}
	if keyword == "minimum" && value < limit {
		return fmt.Errorf("must be at least %d", limit)
	}
	if keyword == "maximum" && value > limit {
		return fmt.Errorf("must be at most %d", limit)
	}
	return nil
}

func checkFormat(arg, v any) error {
	s, ok := v.(string)
	if !ok {
		return nil
	}
	switch arg {
	case "uuid":
		if !uuidPattern.MatchString(s) {
			return errors.New("must be a UUID")
		}
	case "date-time":
		if _, err := time.Parse(time.RFC3339Nano, s); err != nil {
			return errors.New("must be an RFC 3339 date-time")
		}
	default:
		return fmt.Errorf("schema format %v is not supported by this checker", arg)
	}
	return nil
}
