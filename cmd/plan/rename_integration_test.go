package plan

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestRename_ExternalPlanDatabase plans a rename with --plan-host. The old
// names are given back in the temporary schema of the plan database, whose
// public schema has tables of both names that must stay as they are.
func TestRename_ExternalPlanDatabase(t *testing.T) {
	target, planDB := sharedTarget.NewDatabase(t), sharedPlanDB.NewDatabase(t)
	target.Exec(t, `CREATE TABLE users (id serial PRIMARY KEY, email text UNIQUE);`)
	planDB.Exec(t, `CREATE TABLE users (keep int); CREATE TABLE accounts (keep int);`)

	config := externalConfig(target, planDB, writeSchemaFile(t,
		`CREATE TABLE accounts (id serial PRIMARY KEY, email_address text UNIQUE);`))
	config.RenameTables = []string{"users=accounts"}
	config.RenameColumns = []string{"accounts.email=email_address"}

	var statements []string
	for _, group := range generateTestPlan(t, config).Groups {
		for _, step := range group.Steps {
			statements = append(statements, step.SQL)
		}
	}
	require.Equal(t, `ALTER TABLE users RENAME CONSTRAINT users_email_key TO accounts_email_address_key;
ALTER TABLE users RENAME CONSTRAINT users_pkey TO accounts_pkey;
ALTER SEQUENCE users_id_seq RENAME TO accounts_id_seq;
ALTER TABLE users RENAME COLUMN email TO email_address;
ALTER TABLE users RENAME TO accounts;`, strings.Join(statements, "\n"))

	require.Equal(t, []string{"keep"}, planDB.Columns(t, "public", "users"))
	require.Equal(t, []string{"keep"}, planDB.Columns(t, "public", "accounts"))
	require.Equal(t, 0, planDB.Count(t, `SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'pgschema_tmp_%'`))
}
