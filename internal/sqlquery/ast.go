package sqlquery

// Query represents a parsed read-only SELECT / WITH / set-operation query.
type Query struct {
	With        *WithClause
	Body        SetExpr
	OrderBy     []OrderByItem
	Limit       *int64
	LimitParam  *string
	Offset      *int64
	OffsetParam *string
}

type WithClause struct {
	CTEs []CTE
}

type CTE struct {
	Name    string
	Columns []string
	Query   *Query
}

// SetExpr is one of *SelectStmt, *SetOpExpr, or *ParenQuery.
type SetExpr interface {
	setExprNode()
}

type SelectStmt struct {
	Distinct   bool
	DistinctOn []Expr
	Projection []SelectItem
	From       *TableWithJoins
	Where      Expr
	GroupBy    []Expr
	Having     Expr
}

func (*SelectStmt) setExprNode() {}

type SetOpExpr struct {
	Op    string // UNION | INTERSECT | EXCEPT
	All   bool
	Left  SetExpr
	Right SetExpr
}

func (*SetOpExpr) setExprNode() {}

type ParenQuery struct {
	Query *Query
}

func (*ParenQuery) setExprNode() {}

type SelectItem struct {
	Wildcard      bool
	Qualifier     string // non-empty for qual.*
	Expr          Expr
	Alias         string
	HasExplicitAs bool
}

type TableWithJoins struct {
	Primary TableFactor
	Joins   []JoinClause
}

// TableFactor is *TableRef, *SubqueryTable, or *NestedJoinTable.
type TableFactor interface {
	tableFactorNode()
}

type TableRef struct {
	Schema     string // populated only if user wrote a.b (checked against virtual collections / blocked schemas)
	Name       string
	Quoted     bool
	Alias      string
	ColAliases []string
}

func (*TableRef) tableFactorNode() {}

type SubqueryTable struct {
	Query      *Query
	Alias      string
	ColAliases []string
}

func (*SubqueryTable) tableFactorNode() {}

type NestedJoinTable struct {
	Inner *TableWithJoins
}

func (*NestedJoinTable) tableFactorNode() {}

type JoinClause struct {
	Type  string // INNER | LEFT | RIGHT | FULL | CROSS
	Right TableFactor
	On    Expr
	Using []string
}

type OrderByItem struct {
	Expr       Expr
	Desc       *bool
	NullsFirst *bool
}

// Expr is any parsed SQL expression AST node.
type Expr interface {
	exprNode()
}

type IdentExpr struct {
	Name   string
	Quoted bool
}

func (*IdentExpr) exprNode() {}

type CompoundIdentExpr struct {
	Parts []string
}

func (*CompoundIdentExpr) exprNode() {}

type StringLit struct{ Val string }
type IntLit struct{ Val int64 }
type FloatLit struct{ Val float64 }
type BoolLit struct{ Val bool }
type NullLit struct{}
type ParamExpr struct{ Name string }

func (*StringLit) exprNode() {}
func (*IntLit) exprNode()    {}
func (*FloatLit) exprNode()  {}
func (*BoolLit) exprNode()   {}
func (*NullLit) exprNode()   {}
func (*ParamExpr) exprNode() {}

type ArrayLit struct {
	Elements []Expr
}

func (*ArrayLit) exprNode() {}

type IntervalLit struct {
	Value string
	Unit  string // optional trailing datetime field e.g. DAY
}

func (*IntervalLit) exprNode() {}

type ParenExpr struct {
	Inner Expr
}

func (*ParenExpr) exprNode() {}

type UnaryExpr struct {
	Op   string // NOT | - | +
	Expr Expr
}

func (*UnaryExpr) exprNode() {}

type BinaryExpr struct {
	Op    string
	Left  Expr
	Right Expr
}

func (*BinaryExpr) exprNode() {}

type IsExpr struct {
	Expr     Expr
	Not      bool
	Kind     string // NULL | TRUE | FALSE | DISTINCT_FROM
	Distinct Expr   // non-nil when Kind == DISTINCT_FROM
}

func (*IsExpr) exprNode() {}

type InExpr struct {
	Expr     Expr
	Not      bool
	List     []Expr
	Subquery *Query
}

func (*InExpr) exprNode() {}

type AnyAllExpr struct {
	Left  Expr
	Op    string // = | != | <> | < | <= | > | >= | LIKE | ILIKE
	Quant string // ANY | ALL
	Right Expr
}

func (*AnyAllExpr) exprNode() {}

type BetweenExpr struct {
	Expr Expr
	Not  bool
	Low  Expr
	High Expr
}

func (*BetweenExpr) exprNode() {}

type LikeExpr struct {
	Expr    Expr
	Not     bool
	ILike   bool
	Pattern Expr
	Escape  Expr
}

func (*LikeExpr) exprNode() {}

type CaseWhen struct {
	Cond Expr
	Then Expr
}

type CaseExpr struct {
	Operand Expr
	Whens   []CaseWhen
	Else    Expr
}

func (*CaseExpr) exprNode() {}

type CastExpr struct {
	Expr     Expr
	TypeName string
	IsArray  bool
}

func (*CastExpr) exprNode() {}

type ExtractExpr struct {
	Field string
	From  Expr
}

func (*ExtractExpr) exprNode() {}

type SubstringExpr struct {
	Expr Expr
	From Expr
	For  Expr
}

func (*SubstringExpr) exprNode() {}

type TrimExpr struct {
	Mode string // "" | BOTH | LEADING | TRAILING
	What Expr
	From Expr
}

func (*TrimExpr) exprNode() {}

type PositionExpr struct {
	Sub Expr
	In  Expr
}

func (*PositionExpr) exprNode() {}

type ExistsExpr struct {
	Not      bool
	Subquery *Query
}

func (*ExistsExpr) exprNode() {}

type SubqueryExpr struct {
	Query *Query
}

func (*SubqueryExpr) exprNode() {}

type FuncCallExpr struct {
	Schema   string
	Name     string
	Distinct bool
	Star     bool
	Args     []Expr
	OrderBy  []OrderByItem
	Filter   Expr
	Over     *WindowSpec
}

func (*FuncCallExpr) exprNode() {}

type WindowSpec struct {
	PartitionBy []Expr
	OrderBy     []OrderByItem
	Frame       *WindowFrame
}

type WindowFrame struct {
	Units string // ROWS | RANGE | GROUPS
	Start WindowBound
	End   *WindowBound
}

type WindowBound struct {
	Kind string // CURRENT_ROW | UNBOUNDED_PRECEDING | UNBOUNDED_FOLLOWING | PRECEDING | FOLLOWING
	Expr Expr
}
