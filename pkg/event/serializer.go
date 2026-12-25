package event

import "encoding/json"

// Serializer defines a wire serialization contract for event envelopes.
//
// By default, DualGuard uses JSONSerializer together with a PostgreSQL JSONB
// payload column and Envelope.Payload as json.RawMessage so Kafka messages stay
// human-readable JSON (no base64 encoding). Using non-JSON binary codecs
// (Protobuf, Avro) requires wrapping bytes into valid JSON or migrating to a
// BYTEA column with a custom wire envelope and Serializer on both pkg/relay and
// pkg/consumer.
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
