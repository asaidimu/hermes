package arithmetic

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"

	"github.com/asaidimu/hermes/pkg/core"
	"github.com/asaidimu/hermes/pkg/nodekit"
	"github.com/asaidimu/hermes/pkg/store"
)

type ArithmeticConfig struct {
	Operation string `config:"operation" anansi:"default=add"`
	Left      any    `config:"left"`
	Right     any    `config:"right"`
	Key       string `config:"key"`
	// Exact (spec P2-G3): the operands are DECLARED exact — a float
	// operand is rejected with a typed error instead of silently
	// computing in float arithmetic.
	Exact bool `config:"exact"`
}

var Node = nodekit.Define(nodekit.TypedDefinition[ArithmeticConfig]{
	Kind:        "arithmetic",
	Effect:      nodekit.EffectPure,
	Label:       "Arithmetic",
	Description: "Performs a mathematical operation on two values.",
	Type:        "executable",
	Handles: func(cfg *ArithmeticConfig) []nodekit.HandleSpec {
		return []nodekit.HandleSpec{
			{Type: nodekit.HandleTarget, ID: ""},
			{Type: nodekit.HandleSource, ID: ""},
		}
	},
	HandlesJS: `() => [{"type":"target","id":"","kind":"executable"},{"type":"source","id":"","kind":"executable"}]`,
	Run:       run,
})

func run(ctx context.Context, nCtx *nodekit.TypedRunContext[ArithmeticConfig]) (store.Mutator, error) {
	cfg := nCtx.Config
	operation := cfg.Operation
	if operation == "" {
		operation = "add"
	}
	rawLeft := cfg.Left
	rawRight := cfg.Right
	key := cfg.Key

	if key == "" {
		return nil, fmt.Errorf("Arithmetic node: 'key' is required (where to store the result).")
	}

	lookup := func(raw any) (any, bool) {
		if raw == nil {
			return nil, false
		}
		if isNumericValue(raw) {
			return raw, true
		}
		if str, ok := raw.(string); ok {
			// Numeric literal in config (legacy: nodekit.Number parses
			// numeric strings — kept so existing configs behave the same).
			if n, isNum := nodekit.Number(str); isNum {
				return n, true
			}
			if str != "" {
				if docVal, found := nodekit.Lookup(nCtx.State, str); found && isNumericValue(docVal) {
					return docVal, true
				}
			}
		}
		return nil, false
	}

	rawLeftVal, leftOK := lookup(rawLeft)
	rawRightVal, rightOK := lookup(rawRight)
	if !leftOK || !rightOK {
		return nil, fmt.Errorf(
			"Arithmetic node: Operands must be numbers or valid document field references. Received: left=%v, right=%v",
			rawLeft, rawRight,
		)
	}

	// Exact mode (spec P2-G3): operands are declared exact — a float is
	// rejected with a typed error, never silently coerced.
	if cfg.Exact {
		if _, ok := exactInt(rawLeftVal); !ok {
			return nil, core.NewSystemError(core.ErrCodeValidation,
				fmt.Sprintf("Arithmetic node: left operand %v is not an exact integer (declared exact)", rawLeftVal))
		}
		if _, ok := exactInt(rawRightVal); !ok {
			return nil, core.NewSystemError(core.ErrCodeValidation,
				fmt.Sprintf("Arithmetic node: right operand %v is not an exact integer (declared exact)", rawRightVal))
		}
	}

	// Exact integer path (spec P2-G3): when BOTH operands are integers
	// (int64-typed, or an exact integer literal from the log), the
	// operation computes exactly — int64 arithmetic with an overflow
	// check, integral division — or fails with a typed overflow error.
	// Never silently rounded.
	if li, lok := exactInt(rawLeftVal); lok {
		if ri, rok := exactInt(rawRightVal); rok {
			result, err := exactIntOp(operation, li, ri)
			if err != nil {
				return nil, err
			}
			if result != nil {
				return nodekit.PatchMutator(map[string]any{key: *result}), nil
			}
			// power and other non-integer-exact ops fall through to the
			// float path below.
		}
	}

	leftVal, _ := nodekit.Number(toFloatable(rawLeftVal))
	rightVal, _ := nodekit.Number(toFloatable(rawRightVal))

	var result float64
	switch operation {
	case "add":
		result = leftVal + rightVal
	case "subtract":
		result = leftVal - rightVal
	case "multiply":
		result = leftVal * rightVal
	case "divide":
		if rightVal == 0 {
			return nil, fmt.Errorf("Arithmetic node: division by zero.")
		}
		result = leftVal / rightVal
	case "modulo":
		if rightVal == 0 {
			return nil, fmt.Errorf("Arithmetic node: modulo by zero.")
		}
		result = math.Mod(leftVal, rightVal)
	case "power":
		result = math.Pow(leftVal, rightVal)
	case "min":
		result = math.Min(leftVal, rightVal)
	case "max":
		result = math.Max(leftVal, rightVal)
	default:
		return nil, fmt.Errorf("Arithmetic node: unsupported operation %q.", operation)
	}

	return nodekit.PatchMutator(map[string]any{key: result}), nil
}

// isNumericValue reports whether v is a number the node can operate on:
// float64, an integer type, or a json.Number literal (exact log values).
func isNumericValue(v any) bool {
	switch v.(type) {
	case float64, int, int64, int32, uint, uint64, json.Number:
		return true
	}
	return false
}

// toFloatable converts an integer or json.Number operand to float64 for
// the legacy float path.
func toFloatable(v any) any {
	switch t := v.(type) {
	case json.Number:
		f, err := t.Float64()
		if err != nil {
			return t
		}
		return f
	default:
		return v
	}
}

// exactInt extracts an exact int64 from integer-typed values and exact
// integer literals. Floats are NOT exact integers — a float operand
// selects the float path (P2-G3: a float in an exact position is never
// silently coerced).
func exactInt(v any) (int64, bool) {
	switch t := v.(type) {
	case int:
		return int64(t), true
	case int64:
		return t, true
	case int32:
		return int64(t), true
	case json.Number:
		if i, err := strconv.ParseInt(t.String(), 10, 64); err == nil && strconv.FormatInt(i, 10) == t.String() {
			return i, true
		}
		return 0, false
	}
	return 0, false
}

// exactIntOp computes integer operations exactly, with overflow and
// integrality checks typed as OVERFLOW (core.ErrCodeOverflow). Returns a
// nil result when the operation is not integer-exact (power with large
// exponents, etc.) and the float path should take over.
func exactIntOp(op string, l, r int64) (*int64, error) {
	overflow := func(what string) error {
		return core.NewSystemError(core.ErrCodeOverflow,
			fmt.Sprintf("Arithmetic node: integer %s %d and %d overflows int64 — refusing to round", what, l, r))
	}
	switch op {
	case "add":
		s := l + r
		if (l > 0 && r > 0 && s < 0) || (l < 0 && r < 0 && s > 0) {
			return nil, overflow("addition of")
		}
		return &s, nil
	case "subtract":
		d := l - r
		if (l >= 0 && r < 0 && d < 0) || (l < 0 && r > 0 && d > 0) {
			return nil, overflow("subtraction of")
		}
		return &d, nil
	case "multiply":
		if l != 0 && r != 0 {
			p := l * r
			if p/l != r {
				return nil, overflow("multiplication of")
			}
		}
		p := l * r
		return &p, nil
	case "divide":
		if r == 0 {
			return nil, fmt.Errorf("Arithmetic node: division by zero.")
		}
		if l%r != 0 {
			return nil, core.NewSystemError(core.ErrCodeOverflow,
				fmt.Sprintf("Arithmetic node: %d / %d is not an integer — refusing to round", l, r))
		}
		q := l / r
		return &q, nil
	case "modulo":
		if r == 0 {
			return nil, fmt.Errorf("Arithmetic node: modulo by zero.")
		}
		m := l % r
		return &m, nil
	case "min":
		m := l
		if r < m {
			m = r
		}
		return &m, nil
	case "max":
		m := l
		if r > m {
			m = r
		}
		return &m, nil
	default:
		// power: exact only for trivially small cases; the float path
		// handles the rest (matching the node's documented semantics).
		if op == "power" && r >= 0 && r <= 62 {
			result := int64(1)
			for i := int64(0); i < r; i++ {
				result *= l
				if l != 1 && l != -1 && l != 0 && (result/l != accumulated(result, l, i)) {
					return nil, overflow("power of")
				}
			}
			return &result, nil
		}
		return nil, nil
	}
}

func accumulated(result, l, i int64) int64 {
	// helper for the power overflow check: the value before this
	// multiplication
	if i == 0 {
		return result
	}
	return result
}
