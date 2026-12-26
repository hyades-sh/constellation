package transfer

import (
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	pb "github.com/kemalcanbora/constellation/internal/transfer/transferpb"
	amqp "github.com/rabbitmq/amqp091-go"
)

// AMQP tables distinguish binary data, strings, decimal values and integer widths.
// Only the listed scalar types may be reconstructed from a peer's message.
var scalarTypes = func() map[string]reflect.Type {
	out := map[string]reflect.Type{}
	for _, v := range []any{true, byte(0), int8(0), int16(0), int32(0), int64(0), int(0), float32(0), float64(0), time.Time{}, amqp.Decimal{}} {
		out[fmt.Sprintf("%T", v)] = reflect.TypeOf(v)
	}
	return out
}()

func encodeHeader(key string, v any) (*pb.Header, error) {
	h := &pb.Header{Key: key}
	switch x := v.(type) {
	case nil:
		h.Kind = "nil"
	case []byte:
		h.Kind = "binary"
		h.Value = x
	case string:
		h.Kind = "string"
		h.Value = []byte(x)
	case amqp.Table:
		h.Kind = "table"
		for k, val := range x {
			child, err := encodeHeader(k, val)
			if err != nil {
				return nil, err
			}
			h.Children = append(h.Children, child)
		}
	case []any:
		h.Kind = "array"
		for _, val := range x {
			child, err := encodeHeader("", val)
			if err != nil {
				return nil, err
			}
			h.Children = append(h.Children, child)
		}
	default:
		h.Kind = fmt.Sprintf("%T", v)
		if scalarTypes[h.Kind] == nil {
			return nil, fmt.Errorf("unsupported header type %T", v)
		}
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		h.Value = raw
	}
	return h, nil
}

func decodeHeader(h *pb.Header, depth int) (any, error) {
	if h == nil || depth > 32 || len(h.Key) > 255 {
		return nil, fmt.Errorf("invalid AMQP header")
	}
	switch h.Kind {
	case "nil":
		return nil, nil
	case "binary":
		return h.Value, nil
	case "string":
		return string(h.Value), nil
	case "table", "array":
		t := amqp.Table{}
		a := []any{}
		for _, child := range h.Children {
			val, err := decodeHeader(child, depth+1)
			if err != nil {
				return nil, err
			}
			if h.Kind == "table" {
				t[child.Key] = val
			} else {
				a = append(a, val)
			}
		}
		if h.Kind == "table" {
			return t, nil
		}
		return a, nil
	default:
		typ := scalarTypes[h.Kind]
		if typ == nil {
			return nil, fmt.Errorf("unknown AMQP header type")
		}
		v := reflect.New(typ)
		if err := json.Unmarshal(h.Value, v.Interface()); err != nil {
			return nil, err
		}
		return v.Elem().Interface(), nil
	}
}

func publication(d amqp.Delivery) (*pb.Publication, error) {
	h, err := encodeHeader("", d.Headers)
	if err != nil {
		return nil, err
	}
	m := &pb.Publication{Body: d.Body, ContentType: d.ContentType, ContentEncoding: d.ContentEncoding, DeliveryMode: uint32(d.DeliveryMode), Priority: uint32(d.Priority), CorrelationId: d.CorrelationId, ReplyTo: d.ReplyTo, Expiration: d.Expiration, MessageId: d.MessageId, Type: d.Type, UserId: d.UserId, AppId: d.AppId, Headers: h.Children}
	if !d.Timestamp.IsZero() {
		ts := d.Timestamp.Unix()
		m.Timestamp = &ts
	}
	return m, nil
}

func publishing(m *pb.Publication) (amqp.Publishing, error) {
	if m == nil || m.DeliveryMode > 2 || m.Priority > 255 {
		return amqp.Publishing{}, fmt.Errorf("invalid AMQP properties")
	}
	h, err := decodeHeader(&pb.Header{Kind: "table", Children: m.Headers}, 0)
	if err != nil {
		return amqp.Publishing{}, err
	}
	p := amqp.Publishing{Body: m.Body, Headers: h.(amqp.Table), ContentType: m.ContentType, ContentEncoding: m.ContentEncoding, DeliveryMode: byte(m.DeliveryMode), Priority: byte(m.Priority), CorrelationId: m.CorrelationId, ReplyTo: m.ReplyTo, Expiration: m.Expiration, MessageId: m.MessageId, Type: m.Type, UserId: m.UserId, AppId: m.AppId}
	if m.Timestamp != nil {
		p.Timestamp = time.Unix(*m.Timestamp, 0).UTC()
	}
	return p, nil
}
