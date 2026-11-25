// Numeric fidelity (spec P2-G3, INV-7): state values must survive the
// log's JSON round trips exactly. Plain json.Unmarshal decodes every
// number as float64, silently corrupting integers beyond 2^53 (and any
// value with a fractional binary representation). The helpers here
// decode with UseNumber and normalize: integers come back as int64
// (exact), other numbers as float64, and values outside int64 range as
// json.Number — never rounded, never truncated.
package pipeline

import (
	"bytes"
	"encoding/json"
	"strconv"

	"github.com/asaidimu/hermes/pkg/core"
)

// DecodeDeltaJSON parses a recorded state delta (a JSON object) with
// exact-integer semantics.
func DecodeDeltaJSON(data []byte) (map[string]any, error) {
	if len(data) == 0 {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var delta map[string]any
	if err := dec.Decode(&delta); err != nil {
		return nil, core.NewSystemError(core.ErrCodeExecutionFailed,
			"recorded delta is not parseable").WithCause(err)
	}
	if delta == nil {
		return nil, nil
	}
	out := make(map[string]any, len(delta))
	for k, v := range delta {
		out[k] = NormalizeJSONNumber(v)
	}
	return out, nil
}

// NormalizeJSONNumber converts json.Number leaves to int64 when the
// literal is an exact integer, to float64 when it is fractional, and
// leaves it as json.Number when it does not fit int64 (preserving the
// exact literal — never silently rounded). Maps and slices recurse.
func NormalizeJSONNumber(v any) any {
	switch t := v.(type) {
	case json.Number:
		if i, err := strconv.ParseInt(t.String(), 10, 64); err == nil && strconv.FormatInt(i, 10) == t.String() {
			return i
		}
		if f, err := t.Float64(); err == nil {
			return f
		}
		return t
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, vv := range t {
			out[k] = NormalizeJSONNumber(vv)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, vv := range t {
			out[i] = NormalizeJSONNumber(vv)
		}
		return out
	default:
		return v
	}
}
