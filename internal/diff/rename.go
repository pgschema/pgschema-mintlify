package diff

import (
	"fmt"

	"github.com/pgplex/pgschema/ir"
)

// RenameKind is the kind of object a Rename renames.
type RenameKind string

const (
	RenameKindTable      RenameKind = "table"
	RenameKindColumn     RenameKind = "column"
	RenameKindConstraint RenameKind = "constraint"
	RenameKindIndex      RenameKind = "index"
	RenameKindSequence   RenameKind = "sequence"
)

// Rename is a rename the user asked for with --rename-table or
// --rename-column, or the rename of a constraint, index or sequence whose
// generated name follows one. The comparison never produces a Rename: without
// a flag a changed name is a drop and a create. (#49)
type Rename struct {
	Kind RenameKind
	// Table is the table of a column, constraint or index, by the name it has
	// when the statement runs. Empty for a table or a sequence.
	Table string
	From  string
	To    string
}

// GetObjectName implements DiffSource.
func (r *Rename) GetObjectName() string {
	return r.From
}

// Reversed returns the rename that undoes r.
func (r Rename) Reversed() Rename {
	r.From, r.To = r.To, r.From
	return r
}

// SQL returns the statement that renames the object in schema. Names are left
// unqualified when schema is targetSchema, as in every other statement of a
// plan.
func (r Rename) SQL(schema, targetSchema string) string {
	to := ir.QuoteIdentifier(r.To)
	switch r.Kind {
	case RenameKindColumn:
		return fmt.Sprintf("ALTER TABLE %s RENAME COLUMN %s TO %s;",
			qualifyEntityName(schema, r.Table, targetSchema), ir.QuoteIdentifier(r.From), to)
	case RenameKindConstraint:
		return fmt.Sprintf("ALTER TABLE %s RENAME CONSTRAINT %s TO %s;",
			qualifyEntityName(schema, r.Table, targetSchema), ir.QuoteIdentifier(r.From), to)
	case RenameKindIndex:
		return fmt.Sprintf("ALTER INDEX %s RENAME TO %s;", qualifyEntityName(schema, r.From, targetSchema), to)
	case RenameKindSequence:
		return fmt.Sprintf("ALTER SEQUENCE %s RENAME TO %s;", qualifyEntityName(schema, r.From, targetSchema), to)
	default:
		return fmt.Sprintf("ALTER TABLE %s RENAME TO %s;", qualifyEntityName(schema, r.From, targetSchema), to)
	}
}

// Type is the type of the step that makes the rename.
func (r Rename) Type() DiffType {
	switch r.Kind {
	case RenameKindColumn:
		return DiffTypeTableColumn
	case RenameKindConstraint:
		return DiffTypeTableConstraint
	case RenameKindIndex:
		return DiffTypeTableIndex
	case RenameKindSequence:
		return DiffTypeSequence
	default:
		return DiffTypeTable
	}
}

// Path is the path of the object under the name it has before the rename,
// which is the name every other step of the plan uses.
func (r Rename) Path(schema string) string {
	if r.Table != "" {
		return Path(schema, r.Table, r.From)
	}
	return Path(schema, r.From)
}

// Diff returns the step that makes the rename in schema.
func (r Rename) Diff(schema string) Diff {
	return Diff{
		Statements: []SQLStatement{{SQL: r.SQL(schema, schema), CanRunInTransaction: true}},
		Type:       r.Type(),
		Operation:  DiffOperationAlter,
		Path:       r.Path(schema),
		Source:     &r,
	}
}

// SameConstraintDefinition reports whether two constraints differ in name at
// most: the same kind on the same columns with the same options.
func SameConstraintDefinition(a, b *ir.Constraint) bool {
	renamed := *b
	renamed.Name = a.Name
	return constraintsStructurallyEqual(a, &renamed)
}

// SameIndexDefinition reports whether the current index can take the name of
// the desired one: they differ in name at most, and the current index is
// valid. An interrupted CREATE INDEX CONCURRENTLY leaves an invalid index
// behind, which has to be built again and not renamed.
func SameIndexDefinition(current, desired *ir.Index) bool {
	return current.IsValid && indexesStructurallyEqual(current, desired)
}
