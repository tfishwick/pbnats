package pbnats

import (
	"context"
	"fmt"
	"regexp"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/pkg/errors"
	"google.golang.org/protobuf/proto"
)

type AfterPublishFunc[T proto.Message] func(t T, pubAck *jetstream.PubAck, duration time.Duration)

type StreamPublisherConfig[T proto.Message] struct {
	AfterPublishFunc       AfterPublishFunc[T]
	WireFormat             WireFormat
	SubjectFormats         []string
	SkipSubjectFormatCheck bool
}

type StreamPublisher[T proto.Message] struct {
	js             jetstream.JetStream
	wireformat     WireFormat
	cfg            StreamPublisherConfig[T]
	subjectRegexps []*regexp.Regexp
}

func NewStreamPublisher[T proto.Message](js jetstream.JetStream, cfg StreamPublisherConfig[T]) (*StreamPublisher[T], error) {
	// Subject format checks must be explicitly skipped if wanted
	if len(cfg.SubjectFormats) == 0 && !cfg.SkipSubjectFormatCheck {
		return nil, fmt.Errorf("subject formats must be provided or SkipSubjectFormatCheck must be true")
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

	return &StreamPublisher[T]{
		js:             js,
		wireformat:     cfg.WireFormat,
		cfg:            cfg,
		subjectRegexps: subjectRegexps,
	}, nil
}

func (p *StreamPublisher[T]) Publish(ctx context.Context, subject string, msg T) (*jetstream.PubAck, error) {
	startedAt := time.Now()
	_, err := p.validateSubject(subject)
	if err != nil {
		return nil, err
	}

	// Validate
	if msg, ok := any(msg).(interface{ Validate() error }); ok {
		if err := msg.Validate(); err != nil {
			return nil, errors.Wrapf(err, "message validation failed for type %T", msg)
		}
	}

	data, err := marshal(msg, p.wireformat)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to marshal message of type %T to %s", msg, p.wireformat)
	}

	pubAck, err := p.js.Publish(ctx, subject, data)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to publish message of type %T to subject %s", msg, subject)
	}

	if p.cfg.AfterPublishFunc != nil {
		duration := time.Since(startedAt)
		p.cfg.AfterPublishFunc(msg, pubAck, duration)
	}

	return pubAck, nil
}

// validateSubject checks if the subject matches one of StreamPublisherConfig.SubjectFormats.
func (p *StreamPublisher[T]) validateSubject(key string) (map[string]string, error) {
	if p.cfg.SkipSubjectFormatCheck {
		return nil, nil
	}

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
