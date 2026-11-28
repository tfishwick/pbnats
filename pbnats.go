package pbnats

var DefaultWireFormat WireFormat

type WireFormat string

const (
	WireFormatJSON  WireFormat = "json"
	WireFormatProto WireFormat = "proto"
)
