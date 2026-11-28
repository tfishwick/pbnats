// Package protonats provides utilities for interacting with NATS JetStream KeyValue stores using Protobuf messages, with built-in JSON and Protobuf encoding.
package pbnats

import (
	"fmt"
	"reflect"
	"regexp"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func newT[T proto.Message](msg T) T {
	return msg.ProtoReflect().New().Interface().(T)
}

func NewMessage[T proto.Message]() T {
	var zero T
	return reflect.New(reflect.TypeOf(zero).Elem()).Interface().(T)
}

// unmarshal unmarshals data into msg based on the specified ProtoFormat and returns the msg or error if any.
// If the preferred format fails, the other format is tried so binary and legacy JSON payloads
// can coexist while publishers roll forward.
func unmarshal[T proto.Message](data []byte, msg T, format WireFormat) (T, error) {
	switch format {
	case WireFormatJSON:
		// DiscardUnknown keeps readers forward-compatible when a publisher ships new
		// proto fields before every consumer is restarted (e.g. FEEDS feed.stats).
		err := protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(data, msg)
		if err != nil {
			if err2 := proto.Unmarshal(data, msg); err2 == nil {
				return msg, nil
			}
		}
		return msg, err
	case WireFormatProto:
		err := proto.Unmarshal(data, msg)
		if err != nil {
			err2 := protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(data, msg)
			if err2 == nil {
				return msg, nil
			}
		}
		return msg, err
	default:
		return msg, fmt.Errorf("unsupported proto format: %s", format)
	}
}

func marshal[T proto.Message](msg T, format WireFormat) ([]byte, error) {
	switch format {
	case WireFormatJSON:
		return protojson.Marshal(msg)
	case WireFormatProto:
		return proto.Marshal(msg)
	default:
		return nil, fmt.Errorf("unsupported proto format: %s", format)
	}
}

func validateProto[T proto.Message](msg T) error {
	if reflect.ValueOf(msg).IsNil() {
		return fmt.Errorf("message is nil")
	}

	// Check if the message type has a Validate method
	if v, ok := any(msg).(interface{ Validate() error }); ok {
		return v.Validate()
	}

	// If no Validate method, assume it's a valid proto message
	return nil
}

// BuildPatternFromFormat converts a key format with placeholders
// (e.g., "users.{user_id}.names.{name}") into a compiled regex with named capture groups.
func buildSubjectPatternFromFormat(format string) (*regexp.Regexp, error) {
	var builder strings.Builder
	builder.WriteString("^")

	for i := 0; i < len(format); {
		if format[i] == '{' {
			end := strings.IndexByte(format[i:], '}')
			if end == -1 {
				return nil, fmt.Errorf("unterminated placeholder at offset %d", i)
			}
			end += i
			placeholder := format[i+1 : end]
			if placeholder == "" {
				return nil, fmt.Errorf("empty placeholder at offset %d", i)
			}
			// Add named capture group
			builder.WriteString(fmt.Sprintf("(?P<%s>[^\\.]+)", placeholder))
			i = end + 1
		} else {
			c := format[i]
			// Escape regex metacharacters
			if strings.ContainsRune(`.+*?^$()[]{}\|`, rune(c)) {
				builder.WriteByte('\\')
			}
			builder.WriteByte(c)
			i++
		}
	}

	builder.WriteString("$")
	return regexp.Compile(builder.String())
}

// matchSubjectWithPattern matches the given key against the provided regex pattern returning
// a map of placeholder names to their matched values.
func matchSubjectWithPattern(pattern *regexp.Regexp, key string) (map[string]string, error) {
	matches := pattern.FindStringSubmatch(key)
	if matches == nil {
		return nil, nil // no match
	}

	result := make(map[string]string)
	for i, name := range pattern.SubexpNames() {
		if i != 0 && name != "" {
			result[name] = matches[i]
		}
	}
	return result, nil
}

// IsValidSubject validates if a string is a valid NATS subject.
// Valid NATS subjects:
// - Must not be empty
// - Must not exceed 255 characters
// - Can contain alphanumeric characters, dots (.), asterisks (*), greater-than (>), hyphens (-), and underscores (_)
// - Cannot start or end with a dot
// - Cannot have consecutive dots
// - Wildcards: '*' matches one token, '>' matches remaining tokens and must be at the end
func IsValidSubject(subject string) error {
	if subject == "" {
		return fmt.Errorf("subject cannot be empty")
	}

	if len(subject) > 255 {
		return fmt.Errorf("subject exceeds maximum length of 255 characters")
	}

	if strings.HasPrefix(subject, ".") {
		return fmt.Errorf("subject cannot start with a dot")
	}

	if strings.HasSuffix(subject, ".") {
		return fmt.Errorf("subject cannot end with a dot")
	}

	if strings.Contains(subject, "..") {
		return fmt.Errorf("subject cannot contain consecutive dots")
	}

	// Check for '>' wildcard - must be at the end and preceded by a dot or be the only character
	if strings.Contains(subject, ">") {
		if !strings.HasSuffix(subject, ">") {
			return fmt.Errorf("'>' wildcard must be at the end of the subject")
		}
		if len(subject) > 1 && !strings.HasSuffix(subject, ".>") {
			return fmt.Errorf("'>' wildcard must be preceded by a dot")
		}
	}

	// Validate each token
	tokens := strings.Split(subject, ".")
	for i, token := range tokens {
		if token == "" {
			return fmt.Errorf("subject contains empty token")
		}

		// Last token can be '>' or '*' or regular token
		if i == len(tokens)-1 && token == ">" {
			continue
		}

		// Any token can be '*'
		if token == "*" {
			continue
		}

		// Regular token: alphanumeric, hyphen, underscore
		for _, ch := range token {
			if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_') {
				return fmt.Errorf("invalid character '%c' in subject token '%s'", ch, token)
			}
		}
	}

	return nil
}

// SubjectPattern represents a compiled NATS subject wildcard.
// It holds the pre-split tokens to avoid allocations during the matching phase.
type SubjectPattern struct {
	tokens []string
}

// CompileSubjectExp compiles a NATS wildcard string into a SubjectPattern.
// This allocates memory for the tokens once.
func CompileSubjectExp(subject string) *SubjectPattern {
	// NATS optimization: Pre-split the pattern so we don't split the subject
	// on every match attempt.
	return &SubjectPattern{
		tokens: strings.Split(subject, "."),
	}
}

// Match checks if the subject matches the pattern without ANY heap allocations.
// It mimics the logic used in the NATS server's routing (e.g., sublist match).
func (p *SubjectPattern) Match(subject string) bool {
	tokens := p.tokens
	nTokens := len(tokens)
	_ = nTokens

	// 'start' tracks our position in the subject string
	start := 0
	subLen := len(subject)

	for _, token := range tokens {
		// 1. Handle Full Wildcard (>)
		// ">" matches one or more tokens at the tail.
		// It must be the last token in the pattern.
		if token == ">" {
			// Verification: ">" matches "one or more".
			// If we have characters left in the subject, it's a match.
			// If we are already past the end of the subject (start >= subLen),
			// it means there are no tokens left for ">" to match.
			return start < subLen
		}

		// If we ran out of subject characters but still have tokens to match, fail.
		// (Unless the next token is ">", but we handled that above).
		if start >= subLen {
			return false
		}

		// 2. Find the boundary of the current token in the subject
		// usage of strings.IndexByte on the slice subject[start:] is zero-allocation.
		end := start
		if idx := strings.IndexByte(subject[start:], '.'); idx != -1 {
			end = start + idx
		} else {
			end = subLen
		}

		// 3. Match the token
		// If the pattern token is "*", it matches any single token, so we skip comparison.
		// Otherwise, we must match the literal string exactly.
		if token != "*" {
			// Slicing a string in Go does not allocate; it creates a stack header.
			if subject[start:end] != token {
				return false
			}
		}

		// Advance start to the character AFTER the separator
		start = end + 1
	}

	// 4. Exact Consumption Check
	// If we finished the loop, we matched all pattern tokens.
	// We must ensure the subject is also fully consumed.
	//
	// If the subject matched exactly, 'end' was 'subLen' in the last iteration,
	// so 'start' became 'subLen + 1'.
	// If 'start' <= subLen, it means we have leftover tokens in the subject
	// (e.g. pattern "foo", subject "foo.bar").
	return start == subLen+1
}

// SubjectMatches checks if a NATS subject matches a filter pattern.
// The filter can contain wildcards:
// - '*' matches exactly one token
// - '>' matches one or more tokens (must be at the end)
// Returns true if the subject matches the filter pattern.
func SubjectMatches(subject, filter string) bool {
	pattern := CompileSubjectExp(filter)
	return pattern.Match(subject)
}
