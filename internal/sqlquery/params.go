package sqlquery

import (
	"fmt"
	"math"
	"strconv"
	"time"
)

const MaxParamListItems = 1024

// Param is a strongly-typed, OpenAPI 3.0.3-safe named SQL parameter bound natively via PostgreSQL $N placeholders.
// Never interpolated into SQL text and never permitted in identifier positions.
type Param struct {
	Kind        string     `json:"kind" enum:"null,string,int,float,bool,timestamp,strings"`
	StringValue *string    `json:"string_value,omitempty"`
	IntValue    *string    `json:"int_value,omitempty"`
	FloatValue  *float64   `json:"float_value,omitempty"`
	BoolValue   *bool      `json:"bool_value,omitempty"`
	TimeValue   *time.Time `json:"time_value,omitempty"`
	Strings     []string   `json:"strings,omitempty"`
}

type resolvedParam struct {
	kind   string
	val    any
	castTo string // optional explicit PG cast when emitting $N (e.g. "timestamptz", "text[]")
	strVal string // populated for kind=="string" (used by semantic macros & regex checks)
	numVal float64
	intVal int64
}

func validateAndResolveParam(name string, p Param) (resolvedParam, error) {
	if !isValidParamName(name) {
		return resolvedParam{}, fmt.Errorf("%w: invalid parameter name %q", ErrInvalid, name)
	}
	setCount := 0
	if p.StringValue != nil {
		setCount++
	}
	if p.IntValue != nil {
		setCount++
	}
	if p.FloatValue != nil {
		setCount++
	}
	if p.BoolValue != nil {
		setCount++
	}
	if p.TimeValue != nil {
		setCount++
	}
	if p.Strings != nil {
		setCount++
	}

	switch p.Kind {
	case "null":
		if setCount != 0 {
			return resolvedParam{}, fmt.Errorf("%w: parameter %q with kind=null must not set a typed value", ErrInvalid, name)
		}
		return resolvedParam{kind: "null", val: nil}, nil
	case "string":
		if p.StringValue == nil || setCount != 1 {
			return resolvedParam{}, fmt.Errorf("%w: parameter %q with kind=string must set only string_value", ErrInvalid, name)
		}
		return resolvedParam{kind: "string", val: *p.StringValue, strVal: *p.StringValue, castTo: "text"}, nil
	case "int":
		if p.IntValue == nil || setCount != 1 {
			return resolvedParam{}, fmt.Errorf("%w: parameter %q with kind=int must set only int_value", ErrInvalid, name)
		}
		v, err := strconv.ParseInt(*p.IntValue, 10, 64)
		if err != nil {
			return resolvedParam{}, fmt.Errorf("%w: parameter %q has invalid int_value %q", ErrInvalid, name, *p.IntValue)
		}
		var pgVal any = v
		castTo := "bigint"
		if v >= math.MinInt32 && v <= math.MaxInt32 {
			pgVal = int32(v)
			castTo = "integer"
		}
		return resolvedParam{kind: "int", val: pgVal, intVal: v, numVal: float64(v), castTo: castTo}, nil
	case "float":
		if p.FloatValue == nil || setCount != 1 {
			return resolvedParam{}, fmt.Errorf("%w: parameter %q with kind=float must set only float_value", ErrInvalid, name)
		}
		if math.IsNaN(*p.FloatValue) || math.IsInf(*p.FloatValue, 0) {
			return resolvedParam{}, fmt.Errorf("%w: parameter %q float_value must be finite", ErrInvalid, name)
		}
		return resolvedParam{kind: "float", val: *p.FloatValue, numVal: *p.FloatValue, castTo: "double precision"}, nil
	case "bool":
		if p.BoolValue == nil || setCount != 1 {
			return resolvedParam{}, fmt.Errorf("%w: parameter %q with kind=bool must set only bool_value", ErrInvalid, name)
		}
		return resolvedParam{kind: "bool", val: *p.BoolValue, castTo: "boolean"}, nil
	case "timestamp":
		if p.TimeValue == nil || setCount != 1 {
			return resolvedParam{}, fmt.Errorf("%w: parameter %q with kind=timestamp must set only time_value", ErrInvalid, name)
		}
		utc := p.TimeValue.UTC()
		return resolvedParam{kind: "timestamp", val: utc, castTo: "timestamptz"}, nil
	case "strings":
		if p.Strings == nil || setCount != 1 {
			return resolvedParam{}, fmt.Errorf("%w: parameter %q with kind=strings must set only strings", ErrInvalid, name)
		}
		if len(p.Strings) > MaxParamListItems {
			return resolvedParam{}, fmt.Errorf("%w: parameter %q strings exceeds max %d items", ErrInvalid, name, MaxParamListItems)
		}
		cp := make([]string, len(p.Strings))
		copy(cp, p.Strings)
		return resolvedParam{kind: "strings", val: cp, castTo: "text[]"}, nil
	default:
		return resolvedParam{}, fmt.Errorf("%w: parameter %q has unsupported kind %q (allowed: null, string, int, float, bool, timestamp, strings)", ErrInvalid, name, p.Kind)
	}
}

func isValidParamName(name string) bool {
	if len(name) == 0 || len(name) > 64 {
		return false
	}
	if !isIdentStart(name[0]) {
		return false
	}
	for i := 1; i < len(name); i++ {
		if !isIdentCont(name[i]) {
			return false
		}
	}
	return true
}
