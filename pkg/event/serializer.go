package event

import "encoding/json"

// Serializer defines a payload serialization contract.
// Callers use this to marshal domain types into the Envelope's []byte Payload
// and to unmarshal consumed payloads back into domain types.
//
// The interface is intentionally minimal to allow drop-in replacement with
// higher-performance codecs (Protobuf, Avro, easyjson) without changing the
// library's core code paths.
type Serializer interface {
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
}

// JSONSerializer implements Serializer using encoding/json.
// This is the default serializer used throughout DualGuard.
type JSONSerializer struct{}

// Marshal serializes v to JSON bytes.
func (s JSONSerializer) Marshal(v any) ([]byte, error) {
	return json.Marshal(v)
}

// Unmarshal deserializes JSON bytes into v.
func (s JSONSerializer) Unmarshal(data []byte, v any) error {
	return json.Unmarshal(data, v)
}
