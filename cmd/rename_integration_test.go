package cmd

import (
	"os"
	"strings"
	"testing"

	planCmd "github.com/pgplex/pgschema/cmd/plan"
	"github.com/pgplex/pgschema/internal/plan"
	"github.com/stretchr/testify/require"
)

// tryPlanRenames plans schema.sql with --rename-table and --rename-column
// values.
func (db *targetDB) tryPlanRenames(schema string, tables, columns []string) (*plan.Plan, error) {
	return planCmd.GeneratePlan(&planCmd.PlanConfig{
		TargetConnection: db.connection(), Schema: schema, File: "schema.sql",
		RenameTables: tables, RenameColumns: columns,
	}, sharedEmbeddedPG)
}

// statements returns the statements of a plan, one per line.
func statements(p *plan.Plan) string {
	var lines []string
	for _, group := range p.Groups {
		for _, step := range group.Steps {
			lines = append(lines, step.SQL)
		}
	}
	return strings.Join(lines, "\n")
}

// The table most cases rename. Its key is an identity column, whose sequence
// pgschema does not compare, and its constraints have generated names.
const renameUsers = `CREATE TABLE users (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, email text NOT NULL UNIQUE);`

// TestRename covers --rename-table and --rename-column: a name that changed
// in the schema files is renamed on the target, with the rows of the table,
// instead of being dropped and created. (#49)
func TestRename(t *testing.T) {
	cases := []struct {
		name            string
		target, desired string
		tables, columns []string
		// want is the plan, one statement per line.
		want string
	}{
		{
			name:    "column",
			target:  renameUsers,
			desired: `CREATE TABLE users (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, email_address text NOT NULL UNIQUE);`,
			columns: []string{"users.email=email_address"},
			want: `ALTER TABLE users RENAME CONSTRAINT users_email_key TO users_email_address_key;
ALTER TABLE users RENAME COLUMN email TO email_address;`,
		},
		{
			// Nothing is planned for orders: its foreign key follows the table.
			name:    "table",
			target:  renameUsers + `CREATE TABLE orders (id bigint PRIMARY KEY, user_id bigint REFERENCES users (id));`,
			desired: `CREATE TABLE accounts (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, email text NOT NULL UNIQUE); CREATE TABLE orders (id bigint PRIMARY KEY, user_id bigint REFERENCES accounts (id));`,
			tables:  []string{"users=accounts"},
			want: `ALTER TABLE users RENAME CONSTRAINT users_email_key TO accounts_email_key;
ALTER TABLE users RENAME CONSTRAINT users_pkey TO accounts_pkey;
ALTER TABLE users RENAME TO accounts;`,
		},
		{
			// The column flag names the table as the schema files do.
			name:    "table_and_column",
			target:  renameUsers,
			desired: `CREATE TABLE accounts (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, email_address text NOT NULL UNIQUE);`,
			tables:  []string{"users=accounts"},
			columns: []string{"accounts.email=email_address"},
			want: `ALTER TABLE users RENAME CONSTRAINT users_email_key TO accounts_email_address_key;
ALTER TABLE users RENAME CONSTRAINT users_pkey TO accounts_pkey;
ALTER TABLE users RENAME COLUMN email TO email_address;
ALTER TABLE users RENAME TO accounts;`,
		},
		{
			// The table rename is already applied here, so only the column is left.
			name:    "table_already_renamed_and_column",
			target:  `CREATE TABLE accounts (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, email text NOT NULL UNIQUE);`,
			desired: `CREATE TABLE accounts (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, email_address text NOT NULL UNIQUE);`,
			tables:  []string{"users=accounts"},
			columns: []string{"accounts.email=email_address"},
			want: `ALTER TABLE accounts RENAME CONSTRAINT accounts_email_key TO accounts_email_address_key;
ALTER TABLE accounts RENAME COLUMN email TO email_address;`,
		},
		{
			name:    "already_applied",
			target:  `CREATE TABLE accounts (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, email_address text NOT NULL UNIQUE);`,
			desired: `CREATE TABLE accounts (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, email_address text NOT NULL UNIQUE);`,
			tables:  []string{"users=accounts"},
			columns: []string{"accounts.email=email_address"},
			want:    ``,
		},
		{
			// A database that never had the table gets it under the new name.
			name:    "new_database",
			target:  ``,
			desired: `CREATE TABLE accounts (id bigint, email_address text);`,
			tables:  []string{"users=accounts"},
			columns: []string{"accounts.email=email_address"},
			want: `CREATE TABLE IF NOT EXISTS accounts (
    id bigint,
    email_address text
);`,
		},
		{
			name:    "serial_sequence_follows_its_table",
			target:  `CREATE TABLE users (id bigserial PRIMARY KEY, name text);`,
			desired: `CREATE TABLE accounts (id bigserial PRIMARY KEY, name text);`,
			tables:  []string{"users=accounts"},
			want: `ALTER TABLE users RENAME CONSTRAINT users_pkey TO accounts_pkey;
ALTER SEQUENCE users_id_seq RENAME TO accounts_id_seq;
ALTER TABLE users RENAME TO accounts;`,
		},
		{
			name:    "serial_sequence_follows_its_column",
			target:  `CREATE TABLE users (id serial, name text);`,
			desired: `CREATE TABLE users (user_id serial, name text);`,
			columns: []string{"users.id=user_id"},
			want: `ALTER SEQUENCE users_id_seq RENAME TO users_user_id_seq;
ALTER TABLE users RENAME COLUMN id TO user_id;`,
		},
		{
			name: "check_constraint_and_index_follow",
			target: `CREATE TABLE users (id int, email text CHECK (email <> ''));
				CREATE INDEX ON users (email);`,
			desired: `CREATE TABLE users (id int, email_address text CHECK (email_address <> ''));
				CREATE INDEX ON users (email_address);`,
			columns: []string{"users.email=email_address"},
			want: `ALTER TABLE users RENAME CONSTRAINT users_email_check TO users_email_address_check;
ALTER INDEX users_email_idx RENAME TO users_email_address_idx;
ALTER TABLE users RENAME COLUMN email TO email_address;`,
		},
		{
			name: "foreign_key_follows_its_column",
			target: `CREATE TABLE users (id int PRIMARY KEY);
				CREATE TABLE orders (id int, user_id int REFERENCES users (id));`,
			desired: `CREATE TABLE users (id int PRIMARY KEY);
				CREATE TABLE orders (id int, account_id int REFERENCES users (id));`,
			columns: []string{"orders.user_id=account_id"},
			want: `ALTER TABLE orders RENAME CONSTRAINT orders_user_id_fkey TO orders_account_id_fkey;
ALTER TABLE orders RENAME COLUMN user_id TO account_id;`,
		},
		{
			// A name written in the schema files is the user's, and it stays.
			name: "explicit_names_stay",
			target: `CREATE TABLE users (id int, email text, CONSTRAINT users_pkey PRIMARY KEY (id), CONSTRAINT users_email_key UNIQUE (email));
				CREATE INDEX idx_users_email ON users (lower(email));`,
			desired: `CREATE TABLE accounts (id int, email_address text, CONSTRAINT users_pkey PRIMARY KEY (id), CONSTRAINT users_email_key UNIQUE (email_address));
				CREATE INDEX idx_users_email ON accounts (lower(email_address));`,
			tables:  []string{"users=accounts"},
			columns: []string{"accounts.email=email_address"},
			want: `ALTER TABLE users RENAME COLUMN email TO email_address;
ALTER TABLE users RENAME TO accounts;`,
		},
		{
			// PostgreSQL follows the rename in everything that refers to the
			// table or the column by itself, so none of it is planned.
			name: "dependents_postgres_rewrites",
			target: `CREATE TABLE users (id int, email text, active boolean,
					domain text GENERATED ALWAYS AS (split_part(email, '@', 2)) STORED,
					CONSTRAINT users_pk PRIMARY KEY (id), CONSTRAINT email_filled CHECK (email <> ''));
				CREATE TABLE orders (id int, user_id int, CONSTRAINT orders_user_fk FOREIGN KEY (user_id) REFERENCES users (id));
				CREATE VIEW active_users AS SELECT id FROM users WHERE email IS NOT NULL AND active;
				ALTER TABLE users ENABLE ROW LEVEL SECURITY;
				CREATE POLICY own_row ON users USING (email = current_user);
				CREATE INDEX users_lower_idx ON users (lower(email)) WHERE email IS NOT NULL;
				CREATE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
				CREATE TRIGGER touch BEFORE UPDATE OF email ON users FOR EACH ROW EXECUTE FUNCTION touch();
				COMMENT ON COLUMN users.email IS 'login';`,
			desired: `CREATE TABLE accounts (id int, email_address text, active boolean,
					domain text GENERATED ALWAYS AS (split_part(email_address, '@', 2)) STORED,
					CONSTRAINT users_pk PRIMARY KEY (id), CONSTRAINT email_filled CHECK (email_address <> ''));
				CREATE TABLE orders (id int, user_id int, CONSTRAINT orders_user_fk FOREIGN KEY (user_id) REFERENCES accounts (id));
				CREATE VIEW active_users AS SELECT id FROM accounts WHERE email_address IS NOT NULL AND active;
				ALTER TABLE accounts ENABLE ROW LEVEL SECURITY;
				CREATE POLICY own_row ON accounts USING (email_address = current_user);
				CREATE INDEX users_lower_idx ON accounts (lower(email_address)) WHERE email_address IS NOT NULL;
				CREATE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
				CREATE TRIGGER touch BEFORE UPDATE OF email_address ON accounts FOR EACH ROW EXECUTE FUNCTION touch();
				COMMENT ON COLUMN accounts.email_address IS 'login';`,
			tables:  []string{"users=accounts"},
			columns: []string{"accounts.email=email_address"},
			want: `ALTER TABLE users RENAME COLUMN email TO email_address;
ALTER TABLE users RENAME TO accounts;`,
		},
		{
			// Names are SQL identifiers: quoted ones keep their case.
			name:    "quoted_names",
			target:  `CREATE TABLE "User Accounts" ("E-Mail" text, "Id" int);`,
			desired: `CREATE TABLE accounts (email text, "Id" int);`,
			tables:  []string{`"User Accounts"=Accounts`},
			columns: []string{`ACCOUNTS."E-Mail"=email`},
			want: `ALTER TABLE "User Accounts" RENAME COLUMN "E-Mail" TO email;
ALTER TABLE "User Accounts" RENAME TO accounts;`,
		},
		{
			// A column can change with its rename. The change is planned
			// under the old name and runs first.
			name:    "column_changes_with_its_rename",
			target:  `CREATE TABLE users (id int, email varchar(100));`,
			desired: `CREATE TABLE users (id int, email_address text DEFAULT '');`,
			columns: []string{"users.email=email_address"},
			want: `ALTER TABLE users ALTER COLUMN email TYPE text USING email::text;
ALTER TABLE users ALTER COLUMN email SET DEFAULT '';
ALTER TABLE users RENAME COLUMN email TO email_address;`,
		},
		{
			// Two tables can take each other's columns apart: each flag is
			// checked against its own table.
			name:    "same_column_name_in_two_tables",
			target:  `CREATE TABLE a (x int); CREATE TABLE b (x int);`,
			desired: `CREATE TABLE a (y int); CREATE TABLE b (x int);`,
			columns: []string{"a.x=y"},
			want:    `ALTER TABLE a RENAME COLUMN x TO y;`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := newTargetDB(t)
			if tc.target != "" {
				db.Exec(t, tc.target)
			}
			writeFile(t, "schema.sql", tc.desired)

			p, err := db.tryPlanRenames("public", tc.tables, tc.columns)
			require.NoError(t, err)
			require.Equal(t, tc.want, statements(p), "plan:\n%s", p.HumanColored(false))

			// A saved plan carries the renames.
			db.apply(t, "public", reload(t, p))

			// The flags do nothing once the renames are applied, and nothing
			// is left to do without them.
			again, err := db.tryPlanRenames("public", tc.tables, tc.columns)
			require.NoError(t, err)
			require.False(t, again.HasAnyChanges(), "plan:\n%s", sqlOf(again))
			db.requireNoChanges(t, "public")
		})
	}
}

// TestRename_KeepsRows checks what a rename is for: the rows are still there,
// and so is the next value of the serial sequence.
func TestRename_KeepsRows(t *testing.T) {
	db := newTargetDB(t)
	db.Exec(t, `CREATE TABLE users (id serial PRIMARY KEY, email text);
		INSERT INTO users (email) VALUES ('a@example.com'), ('b@example.com');`)
	writeFile(t, "schema.sql", `CREATE TABLE accounts (id serial PRIMARY KEY, email_address text);`)

	p, err := db.tryPlanRenames("public", []string{"users=accounts"}, []string{"accounts.email=email_address"})
	require.NoError(t, err)
	db.apply(t, "public", p)

	require.Equal(t, 2, db.Count(t, `SELECT count(*) FROM accounts WHERE email_address LIKE '%@example.com'`))
	db.Exec(t, `INSERT INTO accounts (email_address) VALUES ('c@example.com')`)
	require.Equal(t, 1, db.Count(t, `SELECT count(*) FROM accounts WHERE id = 3`))
	db.requireNoChanges(t, "public")
}

// TestRename_WithOtherChanges plans a rename together with other changes of
// the same table and of objects that use it. They all run under the old
// names, and the renames come last.
func TestRename_WithOtherChanges(t *testing.T) {
	db := newTargetDB(t)
	db.Exec(t, `CREATE TABLE users (id int, email text, legacy int, CONSTRAINT users_pk PRIMARY KEY (id));
		CREATE FUNCTION count_users() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM users WHERE email IS NOT NULL $$;
		INSERT INTO users VALUES (1, 'a@example.com', 0);`)
	writeFile(t, "schema.sql", `CREATE TABLE accounts (id int, email_address text, created_at timestamptz DEFAULT now(), CONSTRAINT users_pk PRIMARY KEY (id));
		CREATE INDEX accounts_created_idx ON accounts (created_at);
		CREATE TABLE sessions (id int, account_id int REFERENCES accounts (id));
		CREATE VIEW account_emails AS SELECT id, email_address FROM accounts;
		CREATE FUNCTION count_users() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM accounts WHERE email_address IS NOT NULL $$;`)

	flags := [][]string{{"users=accounts"}, {"accounts.email=email_address"}}
	p, err := db.tryPlanRenames("public", flags[0], flags[1])
	require.NoError(t, err)
	sql := statements(p)
	require.True(t, strings.HasSuffix(sql, "ALTER TABLE users RENAME COLUMN email TO email_address;\nALTER TABLE users RENAME TO accounts;"), "plan:\n%s", sql)
	require.Contains(t, sql, "ALTER TABLE users ADD COLUMN created_at")
	require.Contains(t, sql, "ALTER TABLE users DROP COLUMN legacy")

	db.apply(t, "public", p)
	require.Equal(t, 1, db.Count(t, `SELECT count_users()::int`))
	require.Equal(t, 1, db.Count(t, `SELECT count(*) FROM account_emails WHERE email_address = 'a@example.com'`))
	again, err := db.tryPlanRenames("public", flags[0], flags[1])
	require.NoError(t, err)
	require.False(t, again.HasAnyChanges(), "plan:\n%s", sqlOf(again))
	db.requireNoChanges(t, "public")
}

// TestRename_ColumnBecomesNotNull renames a column that also becomes NOT NULL.
// That change takes several steps in groups of their own, all under the old
// name, and the rename still comes last.
func TestRename_ColumnBecomesNotNull(t *testing.T) {
	db := newTargetDB(t)
	db.Exec(t, `CREATE TABLE users (id int, email text); INSERT INTO users VALUES (1, 'a@example.com');`)
	writeFile(t, "schema.sql", `CREATE TABLE users (id int, email_address text NOT NULL);`)

	p, err := db.tryPlanRenames("public", nil, []string{"users.email=email_address"})
	require.NoError(t, err)
	sql := statements(p)
	require.Greater(t, strings.Count(sql, "\n"), 0, "plan:\n%s", sql)
	require.True(t, strings.HasSuffix(sql, "ALTER TABLE users RENAME COLUMN email TO email_address;"), "plan:\n%s", sql)
	require.Equal(t, 1, strings.Count(sql, "email_address"), "plan:\n%s", sql)

	db.apply(t, "public", p)
	require.Equal(t, 1, db.Count(t, `SELECT count(*) FROM users WHERE email_address = 'a@example.com'`))
	db.requireNoChanges(t, "public")
}

// TestRename_AmbiguousNamesAreNotPaired has two indexes of the same
// definition on the renamed column. Nothing says which of the new names
// belongs to which, so neither is renamed: they are rebuilt, as a changed
// index name is without a rename.
func TestRename_AmbiguousNamesAreNotPaired(t *testing.T) {
	db := newTargetDB(t)
	db.Exec(t, `CREATE TABLE users (id int, email text); CREATE INDEX ON users (email); CREATE INDEX ON users (email);`)
	writeFile(t, "schema.sql", `CREATE TABLE users (id int, email_address text); CREATE INDEX ON users (email_address); CREATE INDEX ON users (email_address);`)

	p, err := db.tryPlanRenames("public", nil, []string{"users.email=email_address"})
	require.NoError(t, err)
	sql := statements(p)
	require.NotContains(t, sql, "ALTER INDEX")
	require.Contains(t, sql, "DROP INDEX")
	require.True(t, strings.HasSuffix(sql, "ALTER TABLE users RENAME COLUMN email TO email_address;"), "plan:\n%s", sql)

	db.apply(t, "public", p)
	db.requireNoChanges(t, "public")
}

// TestRename_InvalidIndexIsRebuilt has an index on the renamed column that an
// interrupted CREATE INDEX CONCURRENTLY left invalid. Renaming it would keep
// an index PostgreSQL does not use, so it is dropped and built again.
func TestRename_InvalidIndexIsRebuilt(t *testing.T) {
	db := newTargetDB(t)
	db.Exec(t, `CREATE TABLE users (id int, email text); INSERT INTO users VALUES (1, 'a@example.com'), (2, 'a@example.com');`)
	_, err := db.Connect(t).Exec(`CREATE UNIQUE INDEX CONCURRENTLY users_email_idx ON users (email)`)
	require.Error(t, err)
	db.Exec(t, `DELETE FROM users WHERE id = 2`)
	require.Equal(t, 1, db.Count(t, `SELECT count(*) FROM pg_index WHERE indexrelid = 'users_email_idx'::regclass AND NOT indisvalid`))
	writeFile(t, "schema.sql", `CREATE TABLE users (id int, email_address text); CREATE UNIQUE INDEX ON users (email_address);`)

	p, err := db.tryPlanRenames("public", nil, []string{"users.email=email_address"})
	require.NoError(t, err)
	sql := statements(p)
	require.NotContains(t, sql, "ALTER INDEX users_email_idx RENAME")
	require.Contains(t, sql, "DROP INDEX")
	require.True(t, strings.HasSuffix(sql, "ALTER TABLE users RENAME COLUMN email TO email_address;"), "plan:\n%s", sql)

	db.apply(t, "public", p)
	require.Equal(t, 0, db.Count(t, `SELECT count(*) FROM pg_index WHERE indrelid = 'users'::regclass AND NOT indisvalid`))
	require.Equal(t, 1, db.Count(t, `SELECT count(*) FROM pg_index WHERE indrelid = 'users'::regclass AND indisvalid`))
	db.requireNoChanges(t, "public")
}

// TestRename_NewStepRunsFunctionBody records a limit. The body of a function
// is text, which PostgreSQL does not rewrite, so it holds the new name while
// every other step runs under the old one. A step that runs the function,
// here a new column whose default calls it for the rows that exist, fails in
// apply and the transaction rolls back. The rename and that step take two
// runs.
func TestRename_NewStepRunsFunctionBody(t *testing.T) {
	db := newTargetDB(t)
	db.Exec(t, `CREATE TABLE users (id int); INSERT INTO users VALUES (1);
		CREATE TABLE orders (id int); INSERT INTO orders VALUES (1);`)
	const renamed = `CREATE TABLE accounts (id int);
		CREATE FUNCTION account_count() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM accounts $$;`
	const orders = `CREATE TABLE orders (id int);`
	const ordersWithDefault = `CREATE TABLE orders (id int, n bigint DEFAULT account_count());`
	flag := []string{"users=accounts"}

	writeFile(t, "schema.sql", renamed+ordersWithDefault)
	p, err := db.tryPlanRenames("public", flag, nil)
	require.NoError(t, err)
	require.ErrorContains(t, db.tryApply("public", p), `"accounts" does not exist`, "plan:\n%s", sqlOf(p))
	require.Equal(t, 1, db.Count(t, `SELECT count(*) FROM users`))

	// The rename first, then the column.
	writeFile(t, "schema.sql", renamed+orders)
	p, err = db.tryPlanRenames("public", flag, nil)
	require.NoError(t, err)
	db.apply(t, "public", p)
	writeFile(t, "schema.sql", renamed+ordersWithDefault)
	p, err = db.tryPlanRenames("public", flag, nil)
	require.NoError(t, err)
	db.apply(t, "public", p)
	require.Equal(t, 1, db.Count(t, `SELECT n::int FROM orders`))
	db.requireNoChanges(t, "public")
}

// TestRename_ViewExposingTheColumn renames a column that a view returns under
// its own name. The view's output column changes, so the view is replaced in
// the same plan.
func TestRename_ViewExposingTheColumn(t *testing.T) {
	db := newTargetDB(t)
	db.Exec(t, `CREATE TABLE users (id int, email text); CREATE VIEW emails AS SELECT id, email FROM users;
		INSERT INTO users VALUES (1, 'a@example.com');`)
	writeFile(t, "schema.sql", `CREATE TABLE users (id int, email_address text); CREATE VIEW emails AS SELECT id, email_address FROM users;`)

	p, err := db.tryPlanRenames("public", nil, []string{"users.email=email_address"})
	require.NoError(t, err)
	sql := statements(p)
	require.Contains(t, sql, "DROP VIEW IF EXISTS emails")
	require.True(t, strings.HasSuffix(sql, "ALTER TABLE users RENAME COLUMN email TO email_address;"), "plan:\n%s", sql)

	db.apply(t, "public", p)
	require.Equal(t, 1, db.Count(t, `SELECT count(*) FROM emails WHERE email_address = 'a@example.com'`))
	db.requireNoChanges(t, "public")
}

// TestRename_OtherSchema renames in a schema other than public, where a table
// of the old name and one of the new name also exist in public.
func TestRename_OtherSchema(t *testing.T) {
	db := newTargetDB(t)
	db.Exec(t, `CREATE TABLE users (id int); CREATE TABLE accounts (id int);
		CREATE SCHEMA tenant; CREATE TABLE tenant.users (id serial PRIMARY KEY, email text);
		INSERT INTO tenant.users (email) VALUES ('a@example.com');`)
	writeFile(t, "schema.sql", `CREATE TABLE accounts (id serial PRIMARY KEY, email_address text);`)

	p, err := db.tryPlanRenames("tenant", []string{"users=accounts"}, []string{"accounts.email=email_address"})
	require.NoError(t, err)
	require.Equal(t, `ALTER TABLE users RENAME CONSTRAINT users_pkey TO accounts_pkey;
ALTER SEQUENCE users_id_seq RENAME TO accounts_id_seq;
ALTER TABLE users RENAME COLUMN email TO email_address;
ALTER TABLE users RENAME TO accounts;`, statements(p))
	db.apply(t, "tenant", p)

	require.Equal(t, 1, db.Count(t, `SELECT count(*) FROM tenant.accounts WHERE email_address = 'a@example.com'`))
	require.Equal(t, []string{"id"}, db.Columns(t, "public", "users"))
	require.Equal(t, []string{"id"}, db.Columns(t, "public", "accounts"))
	db.requireNoChanges(t, "tenant")
}

// TestRename_Rejected covers the flags that do not come to a rename. Each is
// an error: a plan that falls back to dropping the table or the column is
// what the flag was given to prevent.
func TestRename_Rejected(t *testing.T) {
	const accounts = `CREATE TABLE accounts (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, email text NOT NULL UNIQUE);`
	cases := []struct {
		name            string
		target, desired string
		config          string
		tables, columns []string
		want            []string
	}{
		// The names
		{name: "typo_in_old_table", target: renameUsers, desired: accounts,
			tables: []string{"usres=accounts"},
			want:   []string{"--rename-table usres=accounts", `the target has no table "usres" or "accounts"`, "would drop table users"}},
		{name: "typo_in_new_table", target: renameUsers, desired: accounts,
			tables: []string{"users=acounts"},
			want:   []string{`table "acounts" is not declared in the schema files`}},
		{name: "table_names_reversed", target: renameUsers, desired: accounts,
			tables: []string{"accounts=users"},
			want:   []string{`table "accounts" is still declared in the schema files`, "swap them"}},
		{name: "old_table_still_declared", target: renameUsers, desired: renameUsers + accounts,
			tables: []string{"users=accounts"},
			want:   []string{`table "users" is still declared in the schema files`}},
		{name: "both_tables_exist", target: renameUsers + `CREATE TABLE accounts (id int);`, desired: accounts,
			tables: []string{"users=accounts"},
			want:   []string{`the target has both table "users" and table "accounts"`}},
		{name: "typo_in_old_column", target: renameUsers, desired: `CREATE TABLE users (id bigint, email_address text);`,
			columns: []string{"users.emial=email_address"},
			want:    []string{"the flag matched no column", `neither column "emial" nor column "email_address"`, "run without this flag"}},
		{name: "typo_in_new_column", target: renameUsers, desired: `CREATE TABLE users (id bigint, email_address text);`,
			columns: []string{"users.email=email_adress"},
			want:    []string{`column "email_adress" of table "users" is not declared in the schema files`}},
		{name: "column_names_reversed", target: renameUsers, desired: `CREATE TABLE users (id bigint, email_address text);`,
			columns: []string{"users.email_address=email"},
			want:    []string{`column "email_address" of table "users" is still declared in the schema files`}},
		{name: "both_columns_exist", target: `CREATE TABLE users (email text, email_address text);`, desired: `CREATE TABLE users (email_address text);`,
			columns: []string{"users.email=email_address"},
			want:    []string{`has both column "email" and column "email_address"`}},
		{name: "column_of_undeclared_table", target: renameUsers, desired: accounts,
			columns: []string{"people.email=email_address"},
			want:    []string{`table "people" is not declared in the schema files`}},
		{name: "column_flag_with_old_table_name", target: renameUsers,
			desired: `CREATE TABLE accounts (id bigint, email_address text);`,
			tables:  []string{"users=accounts"}, columns: []string{"users.email=email_address"},
			want: []string{"Name the table as the schema files do: --rename-column accounts.email=email_address"}},

		// More than one flag for an object
		{name: "chained_flags", target: renameUsers, desired: `CREATE TABLE customers (id bigint, email text);`,
			tables: []string{"users=accounts", "accounts=customers"},
			want:   []string{"Rename flags do not chain", "--rename-table users=customers"}},
		{name: "table_renamed_twice", target: renameUsers, desired: accounts,
			tables: []string{"users=accounts", "users=customers"},
			want:   []string{"another --rename-table names the same table"}},
		{name: "column_renamed_twice", target: renameUsers, desired: `CREATE TABLE users (id bigint, a text, b text);`,
			columns: []string{"users.email=a", "users.email=b"},
			want:    []string{"another --rename-column names the same column"}},
		{name: "same_name", target: renameUsers, desired: renameUsers,
			tables: []string{"users=USERS"},
			want:   []string{"the old and the new name are the same"}},

		// The shape of the values
		{name: "no_new_name", tables: []string{"users"},
			want: []string{"--rename-table users: no = between the old name and the new one", "expected <old>=<new>"}},
		{name: "qualified_table", tables: []string{"public.users=accounts"},
			want: []string{"names are relative to --schema"}},
		{name: "qualified_new_name", tables: []string{"users=public.accounts"},
			want: []string{"the new name is qualified"}},
		{name: "column_without_table", columns: []string{"email=email_address"},
			want: []string{"--rename-column email=email_address: the table is missing", "expected <table>.<old>=<new>"}},
		{name: "qualified_column_table", columns: []string{"public.users.email=email_address"},
			want: []string{"the table is schema-qualified"}},
		{name: "open_quote", tables: []string{`"users=accounts`},
			want: []string{"a double quote is not closed"}},
		{name: "unquoted_special_character", tables: []string{"user-accounts=accounts"},
			want: []string{`unexpected "-" after "user"; put a name with other characters in double quotes`}},
		{name: "empty_name", tables: []string{"=accounts"},
			want: []string{`a name cannot start with "="`}},

		// Tables a rename does not cover yet
		{name: "data_table", target: renameUsers, desired: accounts,
			config: "[data]\ntables = [\"users\"]\n",
			tables: []string{"users=accounts"},
			want:   []string{`table "users" is listed under [data] tables`, "not supported yet"}},
		{name: "column_of_data_table", target: renameUsers, desired: `CREATE TABLE users (id bigint PRIMARY KEY, email_address text);`,
			config:  "[data]\ntables = [\"users\"]\n",
			columns: []string{"users.email=email_address"},
			want:    []string{`table "users" is listed under [data] tables`}},
		{name: "ignored_table", target: renameUsers, desired: accounts,
			config: "[ignore]\ntables = [\"users\"]\n",
			tables: []string{"users=accounts"},
			want:   []string{`table "users" is ignored by pgschema.toml`}},
		{name: "partitioned_table",
			target:  `CREATE TABLE events (id int, day date) PARTITION BY RANGE (day);`,
			desired: `CREATE TABLE logs (id int, day date) PARTITION BY RANGE (day);`,
			tables:  []string{"events=logs"},
			want:    []string{`table "logs" is partitioned`, "not supported yet"}},
		{name: "column_of_partition",
			target: `CREATE TABLE events (id int, day date) PARTITION BY RANGE (day);
				CREATE TABLE events_2026 PARTITION OF events FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');`,
			desired: `CREATE TABLE events (id int, at date) PARTITION BY RANGE (at);
				CREATE TABLE events_2026 PARTITION OF events FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');`,
			columns: []string{"events_2026.day=at"},
			want:    []string{`table "events_2026" is a partition`}},
		{name: "inheritance_parent",
			target:  `CREATE TABLE base (id int); CREATE TABLE child (extra int) INHERITS (base);`,
			desired: `CREATE TABLE root (id int); CREATE TABLE child (extra int) INHERITS (root);`,
			tables:  []string{"base=root"},
			want:    []string{`table "root" has inheritance children`}},
		{name: "column_of_inheritance_child",
			target:  `CREATE TABLE base (id int); CREATE TABLE child (extra int) INHERITS (base);`,
			desired: `CREATE TABLE base (id int); CREATE TABLE child (more int) INHERITS (base);`,
			columns: []string{"child.extra=more"},
			want:    []string{`table "child" inherits from another table`}},
		// PostgreSQL renames a column in every inheritance child, also in one
		// the plan does not hold.
		{name: "inheritance_child_in_another_schema",
			target:  `CREATE TABLE base (id int, val int); CREATE SCHEMA other; CREATE TABLE other.child () INHERITS (base);`,
			desired: `CREATE TABLE base (id int, amount int);`,
			columns: []string{"base.val=amount"},
			want:    []string{`table "base" has inheritance children`}},
		{name: "ignored_inheritance_child",
			target:  `CREATE TABLE base (id int, val int); CREATE TABLE tmp_child () INHERITS (base);`,
			desired: `CREATE TABLE base (id int, amount int);`,
			config:  "[ignore]\ntables = [\"tmp_*\"]\n",
			columns: []string{"base.val=amount"},
			want:    []string{`table "base" has inheritance children`}},

		// Another kind of object has the old name. Without a table to rename,
		// the plan would drop it.
		{name: "old_name_is_a_sequence", target: `CREATE SEQUENCE users;`, desired: accounts,
			tables: []string{"users=accounts"},
			want:   []string{`"users" is a sequence on the target; only tables can be renamed`}},
		{name: "old_name_is_a_view", target: `CREATE TABLE t (id int); CREATE VIEW users AS SELECT id FROM t;`,
			desired: `CREATE TABLE t (id int);` + accounts,
			tables:  []string{"users=accounts"},
			want:    []string{`"users" is a view on the target; only tables can be renamed`}},
		{name: "old_name_is_a_materialized_view", target: `CREATE TABLE t (id int); CREATE MATERIALIZED VIEW users AS SELECT id FROM t;`,
			desired: `CREATE TABLE t (id int);` + accounts,
			tables:  []string{"users=accounts"},
			want:    []string{`"users" is a materialized view on the target; only tables can be renamed`}},
		{name: "old_name_is_a_type", target: `CREATE TYPE users AS (id int);`, desired: accounts,
			tables: []string{"users=accounts"},
			want:   []string{`"users" is a type on the target; only tables can be renamed`}},
		{name: "old_name_is_a_sequence_beside_the_new_table", target: `CREATE SEQUENCE users;` + accounts, desired: accounts,
			tables: []string{"users=accounts"},
			want:   []string{`"users" is a sequence on the target; only tables can be renamed`}},
		{name: "column_of_a_materialized_view",
			target:  `CREATE TABLE t (id int); CREATE MATERIALIZED VIEW users AS SELECT id AS email FROM t;`,
			desired: `CREATE TABLE t (id int); CREATE TABLE users (email_address int);`,
			columns: []string{"users.email=email_address"},
			want:    []string{`"users" is a materialized view on the target; only the columns of tables can be renamed`}},
		{name: "view", target: `CREATE TABLE t (id int); CREATE VIEW v AS SELECT id FROM t;`,
			desired: `CREATE TABLE t (id int); CREATE VIEW w AS SELECT id FROM t;`,
			tables:  []string{"v=w"},
			want:    []string{`table "w" is not declared in the schema files`}},

		// A view that takes over the old name, to keep old queries working
		{name: "old_name_reused",
			target:  `CREATE TABLE users (id int);`,
			desired: `CREATE TABLE accounts (id int); CREATE VIEW users AS SELECT id FROM accounts;`,
			tables:  []string{"users=accounts"},
			want:    []string{`the schema files declare another object named "users"`, "separate run"}},

		// A change that drops the renamed column and adds it again
		{name: "column_recreated",
			target:  `CREATE TABLE t (id int, b int, g int);`,
			desired: `CREATE TABLE t (id int, b int, h int GENERATED ALWAYS AS (b + 1) STORED);`,
			columns: []string{"t.g=h"},
			want:    []string{`cannot rename column "g" to "h"`, "drops and creates it again", "separate run"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := newTargetDB(t)
			if tc.target != "" {
				db.Exec(t, tc.target)
			}
			writeFile(t, "schema.sql", tc.desired)
			if tc.config != "" {
				writeFile(t, "pgschema.toml", tc.config)
			}

			_, err := db.tryPlanRenames("public", tc.tables, tc.columns)
			require.Error(t, err)
			for _, want := range tc.want {
				require.ErrorContains(t, err, want)
			}
		})
	}
}

// TestRename_WithoutTheFlag records what the flags replace: a changed name is
// a drop and a create, and pgschema does not guess otherwise.
func TestRename_WithoutTheFlag(t *testing.T) {
	db := newTargetDB(t)
	db.Exec(t, `CREATE TABLE users (id int, email text);`)
	writeFile(t, "schema.sql", `CREATE TABLE users (id int, email_address text);`)

	sql := statements(db.plan(t, "public"))
	require.Contains(t, sql, "DROP COLUMN email")
	require.Contains(t, sql, "ADD COLUMN email_address")
}

// TestRename_CLI runs the flags through the commands: the listing and the
// plan file name each rename, apply --file takes the flags, and apply --plan
// refuses them.
func TestRename_CLI(t *testing.T) {
	db := newTargetDB(t)
	db.Exec(t, `CREATE TABLE users (id bigserial PRIMARY KEY, email varchar(100) UNIQUE);
		INSERT INTO users (email) VALUES ('a@example.com');`)
	writeFile(t, "schema.sql", `CREATE TABLE accounts (id bigserial PRIMARY KEY, email_address text UNIQUE);`)
	flags := []string{"--file", "schema.sql", "--rename-table", "users=accounts", "--rename-column", "accounts.email=email_address"}

	human, err := db.cli(t, "plan", append(flags, "--output-json", "plan.json", "--output-human", "stdout", "--no-color")...)
	require.NoError(t, err)
	require.Contains(t, human, `Plan: 2 to modify.`)
	require.Contains(t, human, `Sequences:
  ~ users_id_seq (rename to accounts_id_seq)

Tables:
  ~ users (rename to accounts)
    ~ email (column) (rename to email_address)
    ~ users_email_key (constraint) (rename to accounts_email_address_key)
    ~ users_pkey (constraint) (rename to accounts_pkey)
`)
	planFile, err := os.ReadFile("plan.json")
	require.NoError(t, err)
	require.Contains(t, string(planFile), `"label": "rename to accounts"`)
	require.Contains(t, string(planFile), `"label": "rename to email_address"`)

	// A saved plan is already decided.
	_, err = db.cli(t, "apply", "--plan", "plan.json", "--auto-approve", "--rename-table", "users=accounts")
	require.ErrorContains(t, err, "cannot be used with --plan")

	_, err = db.cli(t, "apply", append(flags, "--auto-approve")...)
	require.NoError(t, err)
	require.Equal(t, 1, db.Count(t, `SELECT count(*) FROM accounts WHERE email_address = 'a@example.com'`))

	// The same command line does nothing the second time.
	_, err = db.cli(t, "apply", append(flags, "--auto-approve")...)
	require.NoError(t, err)
	db.requireNoChanges(t, "public")
}
