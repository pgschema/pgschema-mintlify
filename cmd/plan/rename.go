package plan

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pgplex/pgschema/cmd/util"
	"github.com/pgplex/pgschema/internal/diff"
	"github.com/pgplex/pgschema/ir"
)

// Renames (#49, #875)
//
// The schema files describe the end result, so they cannot say that a changed
// name is a rename: the user says so with --rename-table and --rename-column.
// A rename runs when the target still has the old name and the schema files
// declare the new one. The target's catalog decides that, so the same flags
// can be passed to every environment: where the rename is already applied, or
// the table is new, they do nothing.
//
// Planning takes the new names back to the old ones in the plan database,
// where PostgreSQL rewrites everything that refers to the object by itself.
// The comparison then runs in the target's names and holds only the other
// changes of the plan, and the renames are appended after them.

// tableRename is one --rename-table value.
type tableRename struct {
	flag     string // the value as given, for messages
	from, to string
	// pending is set when the target still has the old name.
	pending bool
	// missing is set when the target has neither name.
	missing bool
}

// columnRename is one --rename-column value.
type columnRename struct {
	flag     string
	table    string // the table as the schema files name it
	from, to string
}

// renames is what the rename flags of one run come to.
type renames struct {
	schema  string
	tables  []*tableRename
	columns []*columnRename

	// requested are the renames that still have to run: tables, then columns
	// under the name the table has on the target.
	requested []diff.Rename
	// followers are the constraints, indexes and sequences whose generated
	// names follow a requested rename.
	followers []diff.Rename
}

// parseRenames reads the values of --rename-table and --rename-column.
func parseRenames(schema string, tables, columns []string) (*renames, error) {
	r := &renames{schema: schema}
	for _, value := range tables {
		from, to, err := parseRenamePair(value)
		if err == nil && len(from) != 1 {
			err = fmt.Errorf("the old name is schema-qualified; names are relative to --schema")
		}
		if err != nil {
			return nil, fmt.Errorf("--rename-table %s: %w (expected <old>=<new>)", value, err)
		}
		r.tables = append(r.tables, &tableRename{flag: value, from: from[0], to: to})
	}
	for _, value := range columns {
		from, to, err := parseRenamePair(value)
		if err == nil && len(from) != 2 {
			if len(from) == 1 {
				err = fmt.Errorf("the table is missing")
			} else {
				err = fmt.Errorf("the table is schema-qualified; names are relative to --schema")
			}
		}
		if err != nil {
			return nil, fmt.Errorf("--rename-column %s: %w (expected <table>.<old>=<new>)", value, err)
		}
		r.columns = append(r.columns, &columnRename{flag: value, table: from[0], from: from[1], to: to})
	}
	return r, nil
}

// any reports whether a rename flag was given.
func (r *renames) any() bool {
	return r != nil && len(r.tables)+len(r.columns) > 0
}

// parseRenamePair splits "a.b=c" into the names left of the equals sign and
// the one right of it.
func parseRenamePair(value string) (from []string, to string, err error) {
	rest := strings.TrimSpace(value)
	for {
		var name string
		if name, rest, err = readIdentifier(rest); err != nil {
			return nil, "", err
		}
		from = append(from, name)
		rest = strings.TrimLeft(rest, " ")
		if !strings.HasPrefix(rest, ".") {
			break
		}
		rest = rest[1:]
	}
	if rest == "" {
		return nil, "", fmt.Errorf("no = between the old name and the new one")
	}
	if !strings.HasPrefix(rest, "=") {
		return nil, "", fmt.Errorf("unexpected %q after %q; put a name with other characters in double quotes", rest[:1], from[len(from)-1])
	}
	to, rest, err = readIdentifier(strings.TrimLeft(rest[1:], " "))
	if err != nil {
		return nil, "", err
	}
	switch rest = strings.TrimSpace(rest); {
	case strings.HasPrefix(rest, "."):
		return nil, "", fmt.Errorf("the new name is qualified; give the name alone, since a rename keeps the object where it is")
	case rest != "":
		return nil, "", fmt.Errorf("unexpected %q after the new name", rest)
	}
	return from, to, nil
}

// readIdentifier reads one SQL identifier from the start of text and returns
// it as PostgreSQL would store it, with the text that follows. An unquoted
// name folds to lower case; a name in double quotes is taken as written.
func readIdentifier(text string) (name, rest string, err error) {
	if strings.HasPrefix(text, `"`) {
		var b strings.Builder
		for i := 1; i < len(text); i++ {
			if text[i] != '"' {
				b.WriteByte(text[i])
				continue
			}
			if i+1 < len(text) && text[i+1] == '"' {
				b.WriteByte('"')
				i++
				continue
			}
			if b.Len() == 0 {
				return "", "", fmt.Errorf("a name is empty")
			}
			return b.String(), text[i+1:], nil
		}
		return "", "", fmt.Errorf("a double quote is not closed")
	}
	end := 0
	for end < len(text) {
		c := text[end]
		letter := c == '_' || c >= 0x80 || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		if !letter && (end == 0 || !(c == '$' || (c >= '0' && c <= '9'))) {
			break
		}
		end++
	}
	if end == 0 {
		if text == "" {
			return "", "", fmt.Errorf("a name is missing")
		}
		return "", "", fmt.Errorf("a name cannot start with %q; put a name with other characters in double quotes", text[:1])
	}
	// PostgreSQL folds only ASCII letters in a UTF-8 database.
	fold := func(c rune) rune {
		if c >= 'A' && c <= 'Z' {
			return c + ('a' - 'A')
		}
		return c
	}
	return strings.Map(fold, text[:end]), text[end:], nil
}

// resolve decides for each flag whether its rename still has to run, from the
// target's schema and the schema the files declare.
func (r *renames) resolve(current, declared *ir.Schema, project *util.Config) error {
	byOld := make(map[string]*tableRename)
	byNew := make(map[string]*tableRename)
	for _, t := range r.tables {
		if t.from == t.to {
			return fmt.Errorf("--rename-table %s: the old and the new name are the same", t.flag)
		}
		if byOld[t.from] != nil || byNew[t.to] != nil {
			return fmt.Errorf("--rename-table %s: another --rename-table names the same table", t.flag)
		}
		byOld[t.from], byNew[t.to] = t, t
	}

	for _, t := range r.tables {
		fail := func(format string, args ...any) error {
			return fmt.Errorf("--rename-table %s: %s", t.flag, fmt.Sprintf(format, args...))
		}
		for _, name := range []string{t.from, t.to} {
			if err := renamableName(project, name); err != nil {
				return fail("%v", err)
			}
		}
		if declared.Tables[t.from] != nil {
			return fail("table %q is still declared in the schema files. A rename needs the files to declare the new name only; if the names are the wrong way round, swap them", t.from)
		}
		newTable := declared.Tables[t.to]
		if newTable == nil {
			if next := byOld[t.to]; next != nil {
				return fail("table %q is not declared in the schema files. Rename flags do not chain: give the name the target has and the name the schema files declare, as in --rename-table %s=%s", t.to, ir.QuoteIdentifier(t.from), ir.QuoteIdentifier(next.to))
			}
			return fail("table %q is not declared in the schema files", t.to)
		}
		if err := renamableTable(newTable); err != nil {
			return fail("%v", err)
		}
		oldTable := current.Tables[t.from]
		if oldTable == nil {
			// The flag would do nothing, and the plan would drop whatever
			// else has the old name.
			if kind := otherRelation(current, t.from); kind != "" {
				return fail("%q is a %s on the target; only tables can be renamed", t.from, kind)
			}
		}
		switch {
		case oldTable != nil && current.Tables[t.to] != nil:
			return fail("the target has both table %q and table %q", t.from, t.to)
		case oldTable != nil:
			if err := renamableTable(oldTable); err != nil {
				return fail("%v", err)
			}
			t.pending = true
			r.requested = append(r.requested, diff.Rename{Kind: diff.RenameKindTable, From: t.from, To: t.to})
		case current.Tables[t.to] == nil:
			t.missing = true
		}
	}

	type columnKey struct{ table, column string }
	seen := make(map[columnKey]bool)
	for _, c := range r.columns {
		fail := func(format string, args ...any) error {
			return fmt.Errorf("--rename-column %s: %s", c.flag, fmt.Sprintf(format, args...))
		}
		if c.from == c.to {
			return fail("the old and the new name are the same")
		}
		if seen[columnKey{c.table, c.from}] || seen[columnKey{c.table, c.to}] {
			return fail("another --rename-column names the same column")
		}
		seen[columnKey{c.table, c.from}], seen[columnKey{c.table, c.to}] = true, true
		if err := renamableName(project, c.table); err != nil {
			return fail("%v", err)
		}
		declaredTable := declared.Tables[c.table]
		if declaredTable == nil {
			if t := byOld[c.table]; t != nil {
				return fail("table %q is not declared in the schema files. Name the table as the schema files do: --rename-column %s.%s=%s", c.table, ir.QuoteIdentifier(t.to), ir.QuoteIdentifier(c.from), ir.QuoteIdentifier(c.to))
			}
			return fail("table %q is not declared in the schema files", c.table)
		}
		if err := renamableTable(declaredTable); err != nil {
			return fail("%v", err)
		}
		if hasColumn(declaredTable, c.from) {
			return fail("column %q of table %q is still declared in the schema files. A rename needs the files to declare the new name only; if the names are the wrong way round, swap them", c.from, c.table)
		}
		if !hasColumn(declaredTable, c.to) {
			return fail("column %q of table %q is not declared in the schema files", c.to, c.table)
		}

		// The table under the name it has on the target.
		targetName := c.table
		if t := byNew[c.table]; t != nil && t.pending {
			targetName = t.from
		}
		targetTable := current.Tables[targetName]
		if targetTable == nil {
			// The plan would drop whatever else has the table's name.
			if kind := otherRelation(current, targetName); kind != "" {
				return fail("%q is a %s on the target; only the columns of tables can be renamed", targetName, kind)
			}
			// The table is new on this target, so it is created with the new name.
			continue
		}
		if err := renamableName(project, targetName); err != nil {
			return fail("%v", err)
		}
		if err := renamableTable(targetTable); err != nil {
			return fail("%v", err)
		}
		hasOld, hasNew := hasColumn(targetTable, c.from), hasColumn(targetTable, c.to)
		switch {
		case hasOld && hasNew:
			return fail("table %q on the target has both column %q and column %q", targetName, c.from, c.to)
		case hasOld:
			r.requested = append(r.requested, diff.Rename{Kind: diff.RenameKindColumn, Table: targetName, From: c.from, To: c.to})
		case !hasNew:
			return fail("the flag matched no column: table %q on the target has neither column %q nor column %q. Check the old name; if this target never had the column, run without this flag", targetName, c.from, c.to)
		}
	}
	return nil
}

// renamableName rejects the name of a table that pgschema.toml sets apart.
func renamableName(project *util.Config, table string) error {
	if project.Ignore.ShouldIgnoreTable(table) {
		return fmt.Errorf("table %q is ignored by pgschema.toml", table)
	}
	if project.Data.IsDataTable(table) {
		return fmt.Errorf("table %q is listed under [data] tables; renaming such a table or one of its columns is not supported yet", table)
	}
	return nil
}

// otherRelation names the kind of an object of the schema that has the name a
// table could have and is not one, or returns "" when there is none. A type
// counts: a table and a type cannot share a name.
func otherRelation(schema *ir.Schema, name string) string {
	if view := schema.Views[name]; view != nil {
		if view.Materialized {
			return "materialized view"
		}
		return "view"
	}
	if schema.Sequences[name] != nil {
		return "sequence"
	}
	if schema.Types[name] != nil {
		return "type"
	}
	return ""
}

// renamableTable rejects the tables a rename does not cover yet: a column of
// a partitioned table or of an inheritance tree is one column of several
// tables. PostgreSQL renames it in all of them, also in a child that is
// ignored or lives in another schema, so the children come from the catalog
// and not from the tables of the plan.
func renamableTable(table *ir.Table) error {
	reason := ""
	switch {
	case table.IsPartitioned:
		reason = "is partitioned"
	case table.PartitionOf != "":
		reason = "is a partition"
	case len(table.Inherits) > 0:
		reason = "inherits from another table"
	case len(table.AllInheritanceChildren) > 0:
		reason = "has inheritance children"
	}
	if reason == "" {
		return nil
	}
	return fmt.Errorf("table %q %s; renaming such a table or one of its columns is not supported yet", table.Name, reason)
}

func hasColumn(table *ir.Table, name string) bool {
	return slices.ContainsFunc(table.Columns, func(c *ir.Column) bool { return c.Name == name })
}

// rewind takes the requested renames back in the plan database and returns
// the desired state to compare, which then uses the target's names. declared
// is the desired state as the schema files declare it, read from tempSchema;
// inspect reads it again.
func (r *renames) rewind(ctx context.Context, planDB *util.ConnectionConfig, tempSchema string, current, declared *ir.IR, project *util.Config, inspect func() (*ir.IR, error)) (*ir.IR, error) {
	currentSchema := schemaOrEmpty(current, r.schema)
	if err := r.resolve(currentSchema, schemaOrEmpty(declared, tempSchema), project); err != nil {
		return nil, err
	}
	if len(r.requested) == 0 {
		return declared, nil
	}
	if tempSchema == r.schema {
		return nil, fmt.Errorf("--rename-table and --rename-column need a temporary schema in the plan database")
	}

	db, err := util.Connect(planDB)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to the plan database to plan the renames: %w", err)
	}
	defer db.Close()

	if err := takeBack(ctx, db, tempSchema, r.requested); err != nil {
		return nil, err
	}
	// Generated names do not follow a rename in PostgreSQL: the primary key of
	// a table renamed to accounts is still users_pkey, while the schema files
	// now produce accounts_pkey. With the tables and columns back under their
	// old names, what differs in name alone is paired and renamed as well.
	probe, err := inspect()
	if err != nil {
		return nil, err
	}
	normalizeSchemaNames(probe, tempSchema, r.schema, current.Metadata.QuotedSchemaName)
	r.follow(currentSchema, schemaOrEmpty(probe, r.schema))
	if err := takeBack(ctx, db, tempSchema, r.followers); err != nil {
		return nil, err
	}
	return inspect()
}

func schemaOrEmpty(state *ir.IR, name string) *ir.Schema {
	if schema, ok := state.GetSchema(name); ok {
		return schema
	}
	return &ir.Schema{Name: name}
}

// takeBack runs the renames in reverse in the temporary schema of the plan
// database.
func takeBack(ctx context.Context, db *sql.DB, tempSchema string, list []diff.Rename) error {
	if len(list) == 0 {
		return nil
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to plan the renames: %w", err)
	}
	defer tx.Rollback()
	for _, rename := range list {
		if _, err := tx.ExecContext(ctx, rename.Reversed().SQL(tempSchema, "")); err != nil {
			// duplicate_table, duplicate_column, duplicate_object
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && (pgErr.Code == "42P07" || pgErr.Code == "42701" || pgErr.Code == "42710") {
				return fmt.Errorf("cannot plan the rename of %s %q to %q: the schema files declare another object named %q, and the plan is compared under the old names. Add that object in a separate run, after the rename", rename.Kind, rename.From, rename.To, rename.From)
			}
			return fmt.Errorf("cannot plan the rename of %s %q to %q: giving it the old name back in the plan database failed: %w", rename.Kind, rename.From, rename.To, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to plan the renames: %w", err)
	}
	return nil
}

// follow finds the constraints, indexes and owned sequences of the tables a
// requested rename touches that differ between the target and the desired
// state in name alone. desired has the tables and columns back under their
// old names.
func (r *renames) follow(current, desired *ir.Schema) {
	touched := make(map[string]bool)
	for _, rename := range r.requested {
		if rename.Kind == diff.RenameKindTable {
			touched[rename.From] = true
		} else {
			touched[rename.Table] = true
		}
	}
	for _, name := range slices.Sorted(maps.Keys(touched)) {
		currentTable, desiredTable := current.Tables[name], desired.Tables[name]
		if currentTable == nil || desiredTable == nil {
			continue
		}
		for _, pair := range pairByDefinition(currentTable.Constraints, desiredTable.Constraints, diff.SameConstraintDefinition) {
			r.followers = append(r.followers, diff.Rename{Kind: diff.RenameKindConstraint, Table: name, From: pair[0], To: pair[1]})
		}
		for _, pair := range pairByDefinition(currentTable.Indexes, desiredTable.Indexes, diff.SameIndexDefinition) {
			r.followers = append(r.followers, diff.Rename{Kind: diff.RenameKindIndex, Table: name, From: pair[0], To: pair[1]})
		}
		// A serial column's sequence is named after the table and the column.
		// It follows its column, which is the same one on both sides.
		for _, column := range desiredTable.Columns {
			was, is := ownedSequences(current, name, column.Name), ownedSequences(desired, name, column.Name)
			if len(was) != 1 || len(is) != 1 || was[0] == is[0] {
				continue
			}
			if desired.Sequences[was[0]] != nil || current.Sequences[is[0]] != nil {
				continue
			}
			r.followers = append(r.followers, diff.Rename{Kind: diff.RenameKindSequence, From: was[0], To: is[0]})
		}
	}
}

// pairByDefinition returns the [old, new] names of the objects that one side
// has under one name and the other under another, with the same definition.
// An object is paired only when it has a single match and is its match's only
// one, so nothing is guessed: such an object holds nothing but its definition.
func pairByDefinition[T any](current, desired map[string]T, same func(a, b T) bool) [][2]string {
	var onlyCurrent, onlyDesired []string
	for name := range current {
		if _, ok := desired[name]; !ok {
			onlyCurrent = append(onlyCurrent, name)
		}
	}
	for name := range desired {
		if _, ok := current[name]; !ok {
			onlyDesired = append(onlyDesired, name)
		}
	}
	sort.Strings(onlyCurrent)
	sort.Strings(onlyDesired)

	matches := make(map[string][]string) // old name -> new names
	claimed := make(map[string]int)      // new name -> number of old names
	for _, from := range onlyCurrent {
		for _, to := range onlyDesired {
			if same(current[from], desired[to]) {
				matches[from] = append(matches[from], to)
				claimed[to]++
			}
		}
	}
	var pairs [][2]string
	for _, from := range onlyCurrent {
		if to := matches[from]; len(to) == 1 && claimed[to[0]] == 1 {
			pairs = append(pairs, [2]string{from, to[0]})
		}
	}
	return pairs
}

func ownedSequences(schema *ir.Schema, table, column string) []string {
	var names []string
	for name, sequence := range schema.Sequences {
		if sequence.OwnedByTable == table && sequence.OwnedByColumn == column {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// check rejects a plan that a rename flag cannot stand behind: one that drops
// the object it renames, and one that drops a table when a flag matched none.
func (r *renames) check(diffs []diff.Diff) error {
	if !r.any() {
		return nil
	}
	for _, rename := range r.requested {
		for _, d := range diffs {
			if d.Type != rename.Type() || d.Path != rename.Path(r.schema) {
				continue
			}
			if d.Operation == diff.DiffOperationDrop || d.Operation == diff.DiffOperationRecreate {
				return fmt.Errorf("cannot rename %s %q to %q: another change of this plan drops and creates it again, so the rename would keep nothing. Make that change in a separate run", rename.Kind, rename.From, rename.To)
			}
		}
	}
	var dropped []string
	for _, d := range diffs {
		if d.Type == diff.DiffTypeTable && d.Operation == diff.DiffOperationDrop {
			if names := diff.SplitPath(d.Path); len(names) > 0 {
				dropped = append(dropped, names[len(names)-1])
			}
		}
	}
	if len(dropped) == 0 {
		return nil
	}
	for _, t := range r.tables {
		if t.missing {
			return fmt.Errorf("--rename-table %s: the target has no table %q or %q, and the plan would drop table %s. Check the old name; if that drop is meant, run without this flag",
				t.flag, t.from, t.to, strings.Join(dropped, ", "))
		}
	}
	return nil
}

// steps returns the renames as the last schema steps of the plan. Every other
// step uses the old names, so the objects that follow come first, then the
// columns and then the tables.
func (r *renames) steps() []diff.Diff {
	if r == nil {
		return nil
	}
	var steps []diff.Diff
	add := func(list []diff.Rename, table bool) {
		for _, rename := range list {
			if (rename.Kind == diff.RenameKindTable) == table {
				steps = append(steps, rename.Diff(r.schema))
			}
		}
	}
	add(r.followers, false)
	add(r.requested, false)
	add(r.requested, true)
	return steps
}
