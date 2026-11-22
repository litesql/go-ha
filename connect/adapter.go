package grpc

import (
	"fmt"
	"time"

	sqlv1 "github.com/litesql/go-ha/api/sql/v1"
)

func FromTypedValue(tv *sqlv1.TypedValue) any {
	if tv == nil {
		return nil
	}
	switch tv.Type {
	case sqlv1.ValueType_VALUE_TYPE_NULL, sqlv1.ValueType_VALUE_TYPE_UNSPECIFIED:
		return nil
	case sqlv1.ValueType_VALUE_TYPE_INT64:
		return tv.Int64Val
	case sqlv1.ValueType_VALUE_TYPE_UINT64:
		return tv.Uint64Val
	case sqlv1.ValueType_VALUE_TYPE_DOUBLE:
		return tv.DoubleVal
	case sqlv1.ValueType_VALUE_TYPE_STRING:
		return tv.StringVal
	case sqlv1.ValueType_VALUE_TYPE_BYTES:
		return tv.BytesVal
	case sqlv1.ValueType_VALUE_TYPE_BOOL:
		return tv.BoolVal
	case sqlv1.ValueType_VALUE_TYPE_TIMESTAMP:
		return time.Unix(0, tv.Int64Val).UTC()
	default:
		return nil
	}
}

func FromTypedValueList(list []*sqlv1.TypedValue) []any {
	if list == nil {
		return nil
	}
	out := make([]any, len(list))
	for i, item := range list {
		out[i] = FromTypedValue(item)
	}
	return out
}

func ToTypedValue(val any) (*sqlv1.TypedValue, error) {
	switch v := val.(type) {
	case nil:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_NULL}, nil
	case *any:
		if v == nil || *v == nil {
			return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_NULL}, nil
		}
		return ToTypedValue(*v)
	case string:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_STRING, StringVal: v}, nil
	case []byte:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_BYTES, BytesVal: v}, nil
	case bool:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_BOOL, BoolVal: v}, nil
	case int:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_INT64, Int64Val: int64(v)}, nil
	case int8:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_INT64, Int64Val: int64(v)}, nil
	case int16:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_INT64, Int64Val: int64(v)}, nil
	case int32:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_INT64, Int64Val: int64(v)}, nil
	case int64:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_INT64, Int64Val: v}, nil
	case uint:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_UINT64, Uint64Val: uint64(v)}, nil
	case uint8:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_UINT64, Uint64Val: uint64(v)}, nil
	case uint16:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_UINT64, Uint64Val: uint64(v)}, nil
	case uint32:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_UINT64, Uint64Val: uint64(v)}, nil
	case uint64:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_UINT64, Uint64Val: v}, nil
	case float32:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_DOUBLE, DoubleVal: float64(v)}, nil
	case float64:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_DOUBLE, DoubleVal: v}, nil
	case time.Time:
		return &sqlv1.TypedValue{Type: sqlv1.ValueType_VALUE_TYPE_TIMESTAMP, Int64Val: v.UTC().UnixNano()}, nil
	default:
		return nil, fmt.Errorf("unsupported type: %T", v)
	}
}

func ToTypedValueList(val []any) ([]*sqlv1.TypedValue, error) {
	if val == nil {
		return nil, nil
	}
	list := make([]*sqlv1.TypedValue, len(val))
	for i, item := range val {
		tv, err := ToTypedValue(item)
		if err != nil {
			return nil, err
		}
		list[i] = tv
	}
	return list, nil
}

func FromNamedValue(nv *sqlv1.NamedValue) any {
	if nv == nil {
		return nil
	}

	return FromTypedValue(nv.Value)

}
