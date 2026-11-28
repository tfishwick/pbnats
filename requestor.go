package pbnats

import (
	"context"
	"fmt"
	"regexp"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/pkg/errors"
	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"
)

// HasServiceError returns the string, code, ok if a nats-service-error header is present
func HasServiceError(msg *nats.Msg) (string, int, bool) {
	errStr := msg.Header.Get("nats-service-error")
	if errStr == "" {
		return "", 0, false
	}
	code := 0
	fmt.Sscanf(msg.Header.Get("nats-service-error-code"), "%d", &code)
	return errStr, code, true
}

type RequestorConfig[T proto.Message, P proto.Message] struct {
	WireFormat     WireFormat
	SubjectFormats []string
}

type Requestor[T proto.Message, P proto.Message] struct {
	nc             *nats.Conn
	wireformat     WireFormat
	cfg            RequestorConfig[T, P]
	subjectRegexps []*regexp.Regexp
	r              P
}

func NewRequestor[T proto.Message, P proto.Message](nc *nats.Conn, cfg RequestorConfig[T, P]) (*Requestor[T, P], error) {
	// Validate subject formats
	if len(cfg.SubjectFormats) == 0 {
		return nil, fmt.Errorf("cfg.SubjectFormats is blank")
	}

	// Compile the subject formats into regexps
	subjectRegexps := make([]*regexp.Regexp, 0, len(cfg.SubjectFormats))
	for _, format := range cfg.SubjectFormats {
		re, err := buildSubjectPatternFromFormat(format)
		if err != nil {
			return nil, fmt.Errorf("failed to build subject format regexp for format '%s': %w", format, err)
		}
		subjectRegexps = append(subjectRegexps, re)
	}

	// Set default wire format if not provided
	if cfg.WireFormat == "" {
		cfg.WireFormat = DefaultWireFormat
	}

	return &Requestor[T, P]{
		nc:             nc,
		wireformat:     cfg.WireFormat,
		cfg:            cfg,
		subjectRegexps: subjectRegexps,
		r:              NewMessage[P](),
	}, nil
}

type Response[T proto.Message, R proto.Message] struct {
	Msg     *nats.Msg
	Message R
}

func (p *Requestor[T, P]) Request(ctx context.Context, subject string, timeout time.Duration,
) (*Response[T, P], error) {
	log := zerolog.Ctx(ctx)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	_, err := p.validateSubject(subject)
	if err != nil {
		return nil, err
	}

	pb := NewMessage[T]()

	// Validate request
	if pb, ok := any(pb).(interface{ Validate() error }); ok {
		if err := pb.Validate(); err != nil {
			log.Warn().Err(err).Any("pb", pb).Msgf("request validation failed for type %T", pb)
			return nil, errors.Wrapf(err, "message validation failed for type %T", pb)
		}
	}

	// Marshal request
	data, err := marshal(pb, p.wireformat)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to marshal message of type %T to %s", pb, p.wireformat)
	}

	// Make the request!
	msg, err := p.nc.RequestWithContext(ctx, subject, data)
	if err != nil {
		return nil, errors.Wrapf(err, "request error, type %T to subject %s", data, subject)
	}

	// Unmarshal the response
	message, err := unmarshal(msg.Data, p.r, p.wireformat)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to unmarshal response message of type %T from subject %s", p.r, subject)
	}

	// Validate response
	err = validateProto(message)
	if err != nil {
		return nil, errors.Wrapf(err, "response message validation failed for type %T", message)
	}

	// Return our wrapped response
	response := Response[T, P]{
		Msg:     msg,
		Message: message,
	}
	return &response, nil
}

func (p *Requestor[T, R]) GatherReplies(ctx context.Context, nc *nats.Conn, subj string, pb T, max int, timeout time.Duration,
) ([]R, error) {
	inbox := nats.NewInbox()
	ch := make(chan *nats.Msg, max) // buffer to avoid drops
	sub, err := nc.ChanSubscribe(inbox, ch)
	if err != nil {
		return nil, err
	}
	defer sub.Unsubscribe()

	// Optional: stop after max replies even if sub is still active
	if max > 0 {
		sub.AutoUnsubscribe(max)
	}

	// Deadline for the whole gather
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Marshal request
	data, err := marshal(pb, p.wireformat)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to marshal message of type %T to %s", pb, p.wireformat)
	}

	// Send request (multiple responders can reply to this inbox)
	if err := nc.PublishRequest(subj, inbox, data); err != nil {
		return nil, err
	}
	_ = nc.Flush()

	var out []R
	for {
		select {
		case <-ctx.Done():
			// timeout or caller cancelled; return what we have
			return out, ctx.Err()
		case msg := <-ch:
			// Handle "no responders" status header (from server)
			if msg.Header.Get("Status") == "503" {
				return nil, nats.ErrNoResponders
			}

			// Unmarshal the response
			r := NewMessage[R]()
			message, err := unmarshal(msg.Data, r, p.wireformat)
			if err != nil {
				return nil, errors.Wrapf(err, "failed to unmarshal response message of type %T from subject %s data %q",
					p.r, subj, string(msg.Data))
			}

			// Validate response
			err = validateProto(message)
			if err != nil {
				return nil, errors.Wrapf(err, "response message validation failed for type %T", message)
			}

			out = append(out, r)

			// Option A: stop on count
			if max > 0 && len(out) >= max {
				return out, nil
			}
			// Option B (if you want a sentinel): stop when header says “done”
			if msg.Header.Get("Nats-Last-Reply") == "true" {
				return out, nil
			}
		}
	}
}

// validateSubject checks if the subject matches one of RequestorConfig.SubjectFormats.
func (p *Requestor[T, P]) validateSubject(key string) (map[string]string, error) {
	var matches map[string]string
	for _, re := range p.subjectRegexps {
		m, err := matchSubjectWithPattern(re, key)
		if err != nil {
			return nil, fmt.Errorf("subject '%s' failed format match: %w", key, err)
		}
		if m != nil {
			matches = m
			break
		}
	}
	if matches == nil {
		return nil, fmt.Errorf("subject '%s' must match one of SubjectFormats %v", key, p.cfg.SubjectFormats)
	}
	return matches, nil
}
