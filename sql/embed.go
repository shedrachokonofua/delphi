package sqlschema

import _ "embed"

//go:embed 0001_init.sql
var InitSQL string

//go:embed 0002_full_platform.sql
var Migration0002SQL string
