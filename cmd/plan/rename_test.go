package plan

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseRenamePair(t *testing.T) {
	cases := []struct {
		value string
		from  []string
		to    string
	}{
		{"users=accounts", []string{"users"}, "accounts"},
		{" users = accounts ", []string{"users"}, "accounts"},
		{"Users=ACCOUNTS", []string{"users"}, "accounts"},
		{`"Users"="Accounts"`, []string{"Users"}, "Accounts"},
		{"users.email=email_address", []string{"users", "email"}, "email_address"},
		{`"my.table"."a=b"="c""d"`, []string{"my.table", "a=b"}, `c"d`},
		{"t1.col$1=_c2", []string{"t1", "col$1"}, "_c2"},
		{"tabelle.größe=groesse", []string{"tabelle", "größe"}, "groesse"},
		{"a.b.c=d", []string{"a", "b", "c"}, "d"},
	}
	for _, tc := range cases {
		from, to, err := parseRenamePair(tc.value)
		require.NoError(t, err, tc.value)
		require.Equal(t, tc.from, from, tc.value)
		require.Equal(t, tc.to, to, tc.value)
	}

	for value, want := range map[string]string{
		"":               "a name is missing",
		"users":          "no = between",
		"users=":         "a name is missing",
		"users=a b":      `unexpected "b" after the new name`,
		"users=a.b":      "the new name is qualified",
		`"users`:         "a double quote is not closed",
		`""=a`:           "a name is empty",
		"1users=a":       `a name cannot start with "1"`,
		"users accounts": `unexpected "a" after "users"`,
	} {
		_, _, err := parseRenamePair(value)
		require.ErrorContains(t, err, want, value)
	}
}

func TestPairByDefinition(t *testing.T) {
	same := func(a, b string) bool { return a == b }
	pairs := func(current, desired map[string]string) [][2]string {
		return pairByDefinition(current, desired, same)
	}

	// Same name on both sides: nothing to pair, whatever the definitions.
	require.Empty(t, pairs(map[string]string{"a": "x"}, map[string]string{"a": "y"}))
	// One on each side with the same definition.
	require.Equal(t, [][2]string{{"old", "new"}}, pairs(
		map[string]string{"old": "x", "kept": "k"}, map[string]string{"new": "x", "kept": "k"}))
	// A different definition is a drop and a create.
	require.Empty(t, pairs(map[string]string{"old": "x"}, map[string]string{"new": "y"}))
	// Two candidates on either side: not paired.
	require.Empty(t, pairs(map[string]string{"a": "x", "b": "x"}, map[string]string{"c": "x", "d": "x"}))
	require.Empty(t, pairs(map[string]string{"a": "x"}, map[string]string{"c": "x", "d": "x"}))
	require.Empty(t, pairs(map[string]string{"a": "x", "b": "x"}, map[string]string{"c": "x"}))
	// The others still pair.
	require.Equal(t, [][2]string{{"p", "q"}}, pairs(
		map[string]string{"a": "x", "b": "x", "p": "z"}, map[string]string{"c": "x", "d": "x", "q": "z"}))
}
