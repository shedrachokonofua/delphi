package sqlquery

import "errors"

const (
	MaxSQLBytes       = 16 * 1024
	MaxASTDepth       = 24
	MaxJoinsPerSelect = 6
	MaxCTEs           = 8
	MaxSearchMacros   = 3
	MaxParams         = 256
	MaxQueryRows      = 2000
	DefaultQueryRows  = 500
	MaxQueryBytes     = 240 * 1024
	DefaultTimeoutMs  = 2000
	MaxTimeoutMs      = 5000
	MaxRegexChars     = 256
	MaxOrdinalPos     = 64

	internalPrefix = "__delphi_"
)

var (
	// ErrInvalid indicates syntax error, disallowed SQL construct, unknown table/column, or safety limit exceeded.
	ErrInvalid = errors.New("invalid sql query")
	// ErrTimeout indicates PostgreSQL statement_timeout or context deadline was exceeded.
	ErrTimeout = errors.New("sql query timed out")
	// ErrForbidden indicates caller lacks permission to query a referenced collection.
	ErrForbidden = errors.New("forbidden sql query")
)
