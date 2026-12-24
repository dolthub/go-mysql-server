package enginetest_test

import (
	"context"
	gosql "database/sql"
	"fmt"
	"math"
	"os"
	"testing"

	"github.com/dolthub/vitess/go/mysql"
	querypb "github.com/dolthub/vitess/go/vt/proto/query"
	_ "github.com/go-sql-driver/mysql"
	"github.com/gocraft/dbr/v2"
	"github.com/stretchr/testify/require"

	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/server"
	"github.com/dolthub/go-mysql-server/sql"
)

var (
	address   = "localhost"
	noUserFmt = "no_user:@tcp(%s:%d)/"
)

// initTestServer initializes an in-memory server with the given port, but does not start it.
func initTestServer(port int) (*server.Server, error) {
	pro := memory.NewDBProvider()
	engine := sqle.NewDefault(pro)
	config := server.Config{
		Protocol: "tcp",
		Address:  fmt.Sprintf("%s:%d", address, port),
	}
	sessBuilder := func(ctx context.Context, conn *mysql.Conn, addr string) (sql.Session, error) {
		return memory.NewSession(sql.NewBaseSessionWithVariables(engine.Variables()), pro), nil
	}
	s, err := server.NewServer(config, engine, sql.ContextFactoryWithVariables(engine.Variables()), sessBuilder, nil)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// TestSmoke checks that an in-memory server can be started and stopped without error.
func TestSmoke(t *testing.T) {
	port, err := sql.GetEmptyPort()
	require.NoError(t, err)

	s, err := initTestServer(port)
	require.NoError(t, err)
	go s.Start()
	defer s.Close()

	conn, err := dbr.Open("mysql", fmt.Sprintf(noUserFmt, address, port), nil)
	require.NoError(t, err)
	defer conn.Close()

	require.NoError(t, conn.Ping())
}

type serverScriptTestAssertion struct {
	query  string
	isExec bool
	args   []any
	skip   bool

	expectErr            bool
	expectedRowsAffected int64
	expectedRows         []any

	// can't avoid writing custom comparator because of how gosql.Rows.Scan() works
	checkRows func(t *testing.T, rows *gosql.Rows, expectedRows []any) (bool, error)
}

type serverScriptTest struct {
	name       string
	setup      []string
	assertions []serverScriptTestAssertion
}

func TestServerPreparedStatements(t *testing.T) {
	tests := []serverScriptTest{
		{
			name: "read json-wrapped decimal values",
			setup: []string{
				"create table json_tbl (id int primary key, j json);",
				"insert into json_tbl values (0, cast(213.4 as json));",
				`insert into json_tbl values (1, cast("213.4" as json));`,
			},
			assertions: []serverScriptTestAssertion{
				{
					query:  "select cast(321.4 as json)",
					isExec: false,
					expectedRows: []any{
						[]float64{321.4},
					},
					checkRows: func(t *testing.T, rows *gosql.Rows, expectedRows []any) (bool, error) {
						var i float64
						var rowNum int
						for rows.Next() {
							if err := rows.Scan(&i); err != nil {
								return false, err
							}
							if rowNum >= len(expectedRows) {
								return false, nil
							}
							if i != expectedRows[rowNum].([]float64)[0] {
								return false, nil
							}
							rowNum++
						}
						return true, nil
					},
				},
				{
					query:  "select j from json_tbl",
					isExec: false,
					expectedRows: []any{
						[]float64{213.4},
						[]float64{213.4},
					},
					checkRows: func(t *testing.T, rows *gosql.Rows, expectedRows []any) (bool, error) {
						var i float64
						var rowNum int
						for rows.Next() {
							if err := rows.Scan(&i); err != nil {
								return false, err
							}
							if rowNum >= len(expectedRows) {
								return false, nil
							}
							if i != expectedRows[rowNum].([]float64)[0] {
								return false, nil
							}
							rowNum++
						}
						return true, nil
					},
				},
			},
		},
		{
			name: "prepared inserts with big ints",
			setup: []string{
				"create table signed_tbl (i bigint signed);",
				"create table unsigned_tbl (i bigint unsigned);",
			},
			assertions: []serverScriptTestAssertion{
				{
					query:                "insert into unsigned_tbl values (?)",
					args:                 []any{uint64(math.MaxInt64)},
					isExec:               true,
					expectedRowsAffected: 1,
				},
				{
					query:                "insert into unsigned_tbl values (?)",
					args:                 []any{uint64(math.MaxInt64 + 1)},
					isExec:               true,
					expectedRowsAffected: 1,
				},
				{
					query:                "insert into unsigned_tbl values (?)",
					args:                 []any{uint64(math.MaxUint64)},
					isExec:               true,
					expectedRowsAffected: 1,
				},
				{
					query:     "insert into unsigned_tbl values (?)",
					args:      []any{int64(-1)},
					isExec:    true,
					expectErr: true,
				},
				{
					query:     "insert into unsigned_tbl values (?)",
					args:      []any{int64(math.MinInt64)},
					isExec:    true,
					expectErr: true,
				},
				{
					query: "select * from unsigned_tbl order by i",
					expectedRows: []any{
						[]uint64{uint64(math.MaxInt64)},
						[]uint64{uint64(math.MaxInt64 + 1)},
						[]uint64{uint64(math.MaxUint64)},
					},
					checkRows: func(t *testing.T, rows *gosql.Rows, expectedRows []any) (bool, error) {
						var i uint64
						var rowNum int
						for rows.Next() {
							if err := rows.Scan(&i); err != nil {
								return false, err
							}
							if rowNum >= len(expectedRows) {
								return false, nil
							}
							if i != expectedRows[rowNum].([]uint64)[0] {
								return false, nil
							}
							rowNum++
						}
						return true, nil
					},
				},

				{
					query:                "insert into signed_tbl values (?)",
					args:                 []any{uint64(math.MaxInt64)},
					isExec:               true,
					expectedRowsAffected: 1,
				},
				{
					query:     "insert into signed_tbl values (?)",
					args:      []any{uint64(math.MaxInt64 + 1)},
					isExec:    true,
					expectErr: true,
				},
				{
					query:                "insert into signed_tbl values (?)",
					args:                 []any{int64(-1)},
					isExec:               true,
					expectedRowsAffected: 1,
				},
				{
					query:                "insert into signed_tbl values (?)",
					args:                 []any{int64(math.MinInt64)},
					isExec:               true,
					expectedRowsAffected: 1,
				},
				{
					query: "select * from signed_tbl order by i",
					expectedRows: []any{
						[]int64{int64(math.MinInt64)},
						[]int64{int64(-1)},
						[]int64{int64(math.MaxInt64)},
					},
					checkRows: func(t *testing.T, rows *gosql.Rows, expectedRows []any) (bool, error) {
						var i int64
						var rowNum int
						for rows.Next() {
							if err := rows.Scan(&i); err != nil {
								return false, err
							}
							if rowNum >= len(expectedRows) {
								return false, fmt.Errorf("expected %d rows, got more", len(expectedRows))
							}
							if i != expectedRows[rowNum].([]int64)[0] {
								return false, fmt.Errorf("expected %d, got %d", expectedRows[rowNum].([]int64)[0], i)
							}
							rowNum++
						}
						return true, nil
					},
				},
			},
		},
		{
			name: "regression test for incorrectly setting QFlagMax1Row flag",
			setup: []string{
				"create table test(c0 int not null, c1 int not null, pk int primary key, key (c0, c1));",
				"insert into test values (2, 3, 1), (5, 6, 4), (2, 3, 7);",
			},
			assertions: []serverScriptTestAssertion{
				{
					query: "select * from test where c0 = 2 and c1 = 3 order by pk;",
					expectedRows: []any{
						[]uint64{uint64(2), uint64(3), uint64(1)},
						[]uint64{uint64(2), uint64(3), uint64(7)},
					},
					checkRows: func(t *testing.T, rows *gosql.Rows, expectedRows []any) (bool, error) {
						var c0, c1, pk uint64
						var rowNum int
						for rows.Next() {
							err := rows.Scan(&c0, &c1, &pk)
							require.NoError(t, err)
							if err != nil {
								return false, err
							}
							require.Less(t, rowNum, len(expectedRows))
							if rowNum >= len(expectedRows) {
								return false, nil
							}
							require.Equal(t, c0, expectedRows[rowNum].([]uint64)[0])
							if c0 != expectedRows[rowNum].([]uint64)[0] {
								return false, nil
							}
							require.Equal(t, c1, expectedRows[rowNum].([]uint64)[1])
							if c1 != expectedRows[rowNum].([]uint64)[1] {
								return false, nil
							}
							require.Equal(t, pk, expectedRows[rowNum].([]uint64)[2])
							if pk != expectedRows[rowNum].([]uint64)[2] {
								return false, nil
							}
							rowNum++
						}
						return true, nil
					},
				},
			},
		},
	}

	port, perr := sql.GetEmptyPort()
	require.NoError(t, perr)

	s, serr := initTestServer(port)
	require.NoError(t, serr)
	go s.Start()
	defer s.Close()

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conn, cerr := dbr.Open("mysql", fmt.Sprintf(noUserFmt, address, port), nil)
			require.NoError(t, cerr)
			defer conn.Close()

			commonSetup := []string{
				"create database test_db;",
				"use test_db;",
			}
			commonTeardown := []string{
				"drop database test_db",
			}
			for _, stmt := range append(commonSetup, test.setup...) {
				_, err := conn.Exec(stmt)
				require.NoError(t, err)
			}
			for _, assertion := range test.assertions {
				t.Run(assertion.query, func(t *testing.T) {
					if assertion.skip {
						t.Skip()
					}
					if assertion.isExec {
						res, err := conn.Exec(assertion.query, assertion.args...)
						if assertion.expectErr {
							require.Error(t, err)
							return
						}
						require.NoError(t, err)
						rowsAffected, err := res.RowsAffected()
						require.NoError(t, err)
						require.Equal(t, assertion.expectedRowsAffected, rowsAffected)
						return
					}
					rows, err := conn.Query(assertion.query, assertion.args...)
					if assertion.expectErr {
						require.Error(t, err)
						return
					} else {
						require.NoError(t, err)
					}
					ok, err := assertion.checkRows(t, rows, assertion.expectedRows)
					require.NoError(t, err)
					require.True(t, ok)
				})
			}
			for _, stmt := range commonTeardown {
				_, err := conn.Exec(stmt)
				require.NoError(t, err)
			}
		})
	}
}

func TestServerVariables(t *testing.T) {
	hostname, herr := os.Hostname()
	require.NoError(t, herr)

	port, perr := sql.GetEmptyPort()
	require.NoError(t, perr)

	s, serr := initTestServer(port)
	require.NoError(t, serr)

	go s.Start()
	defer s.Close()

	tests := []serverScriptTest{
		{
			name:  "test that config system variables are properly set",
			setup: []string{},
			assertions: []serverScriptTestAssertion{
				{
					query:  "select @@hostname, @@port, @@net_read_timeout, @@net_write_timeout",
					isExec: false,
					expectedRows: []any{
						sql.Row{hostname, port, 1, 1},
					},
					checkRows: func(t *testing.T, rows *gosql.Rows, expectedRows []any) (bool, error) {
						var resHostname string
						var resPort int
						var resNetReadTimeout int
						var resNetWriteTimeout int
						var rowNum int
						for rows.Next() {
							if err := rows.Scan(&resHostname, &resPort, &resNetReadTimeout, &resNetWriteTimeout); err != nil {
								return false, err
							}
							if rowNum >= len(expectedRows) {
								return false, nil
							}
							expectedRow := expectedRows[rowNum].(sql.Row)
							require.Equal(t, expectedRow[0].(string), resHostname)
							require.Equal(t, expectedRow[1].(int), resPort)
						}
						return true, nil
					},
				},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conn, cerr := dbr.Open("mysql", fmt.Sprintf(noUserFmt, address, port), nil)
			require.NoError(t, cerr)
			defer conn.Close()
			commonSetup := []string{
				"create database test_db;",
				"use test_db;",
			}
			commonTeardown := []string{
				"drop database test_db",
			}
			for _, stmt := range append(commonSetup, test.setup...) {
				_, err := conn.Exec(stmt)
				require.NoError(t, err)
			}
			for _, assertion := range test.assertions {
				t.Run(assertion.query, func(t *testing.T) {
					if assertion.skip {
						t.Skip()
					}
					rows, err := conn.Query(assertion.query, assertion.args...)
					if assertion.expectErr {
						require.Error(t, err)
						return
					}
					require.NoError(t, err)

					ok, err := assertion.checkRows(t, rows, assertion.expectedRows)
					require.NoError(t, err)
					require.True(t, ok)
				})
			}
			for _, stmt := range append(commonTeardown) {
				_, err := conn.Exec(stmt)
				require.NoError(t, err)
			}
		})
	}
}

// TestServerZerofill checks that values of ZEROFILL columns are padded with zeros in text results, with the column
// metadata MySQL sends for them, and that other expressions on them aren't. It uses vitess's client, since
// go-sql-driver parses integers in text results.
func TestServerZerofill(t *testing.T) {
	port, err := sql.GetEmptyPort()
	require.NoError(t, err)
	s, err := initTestServer(port)
	require.NoError(t, err)
	go s.Start()
	defer s.Close()

	conn, err := mysql.Connect(context.Background(), &mysql.ConnParams{Host: address, Port: port, Uname: "root"})
	require.NoError(t, err)
	defer conn.Close()

	for _, stmt := range []string{
		"create database zerofill_db",
		"use zerofill_db",
		"create table z (pk int primary key, a tinyint(1) unsigned zerofill, c int(11) unsigned zerofill, e bigint(20) zerofill, h int(4) zerofill)",
		"insert into z values (1, 5, 42, 7, 123456), (2, null, 0, null, 12)",
		"create table fz (pk int primary key, f float zerofill, d double zerofill, n decimal(8,2) zerofill, n2 decimal(10,0) zerofill, fu float unsigned, nu decimal(6,2) unsigned)",
		"insert into fz values (1, 1.5, 1.5, 1.5, 42, 1.5, 1.5), (2, 0, 0, 0, 0, 0, 0), (3, 123.25, 0.25, 123456.78, 9999999999, 2, 3)",
	} {
		_, err = conn.ExecuteFetch(stmt, 0, false)
		require.NoError(t, err)
	}

	type field struct {
		name     string
		length   uint32
		zerofill bool
	}
	query := func(q string) ([]field, [][]string) {
		res, err := conn.ExecuteFetch(q, 100, true)
		require.NoError(t, err)
		var fields []field
		for _, f := range res.Fields {
			fields = append(fields, field{
				name:     f.Name,
				length:   f.ColumnLength,
				zerofill: f.Flags&uint32(querypb.MySqlFlag_ZEROFILL_FLAG) != 0,
			})
		}
		var rows [][]string
		for _, row := range res.Rows {
			var strs []string
			for _, v := range row {
				if v.IsNull() {
					strs = append(strs, "NULL")
				} else {
					strs = append(strs, v.ToString())
				}
			}
			rows = append(rows, strs)
		}
		return fields, rows
	}

	zerofillFlags := func(fields []field) []bool {
		var flags []bool
		for _, f := range fields {
			flags = append(flags, f.zerofill)
		}
		return flags
	}

	fields, rows := query("select a, c, e, h from z order by pk")
	require.Equal(t, []field{{"a", 1, true}, {"c", 11, true}, {"e", 20, true}, {"h", 4, true}}, fields)
	require.Equal(t, [][]string{
		{"5", "00000000042", "00000000000000000007", "123456"},
		{"NULL", "00000000000", "NULL", "0012"},
	}, rows)

	// Column references keep ZEROFILL through derived tables and aliases, but other expressions don't.
	fields, rows = query("select d.c, d.c2, abs(d.c), coalesce(d.c), (select max(c) from z), d.c + 1 from (select c, c c2 from z where pk = 1) d")
	require.Equal(t, []bool{true, true, false, false, false, false}, zerofillFlags(fields))
	require.Equal(t, [][]string{{"00000000042", "00000000042", "42", "42", "42", "43"}}, rows)

	fields, rows = query("select c, count(*) from z group by c order by c")
	require.Equal(t, []bool{true, false}, zerofillFlags(fields))
	require.Equal(t, [][]string{{"00000000000", "1"}, {"00000000042", "1"}}, rows)

	// FLOAT, DOUBLE and DECIMAL are padded to the width of their column: 12 for FLOAT, 22 for DOUBLE, and the
	// digits and decimal point of a DECIMAL.
	fields, rows = query("select f, d, n, n2, fu, nu from fz order by pk")
	require.Equal(t, []field{{"f", 12, true}, {"d", 22, true}, {"n", 9, true}, {"n2", 10, true}, {"fu", 12, false}, {"nu", 7, false}}, fields)
	require.Equal(t, [][]string{
		{"0000000001.5", "00000000000000000001.5", "000001.50", "0000000042", "1.5", "1.50"},
		{"000000000000", "0000000000000000000000", "000000.00", "0000000000", "0", "0.00"},
		{"000000123.25", "0000000000000000000.25", "123456.78", "9999999999", "2", "3.00"},
	}, rows)

	fields, rows = query("select n, max(n), abs(n), n + 0 from fz where pk = 1 group by n")
	require.Equal(t, []bool{true, false, false, false}, zerofillFlags(fields))
	require.Equal(t, [][]string{{"000001.50", "1.50", "1.50", "1.50"}}, rows)

	res, err := conn.ExecuteFetch("select f, n, fu, f + 0 from fz limit 1", 1, true)
	require.NoError(t, err)
	unsigned := func(f *querypb.Field) bool { return f.Flags&uint32(querypb.MySqlFlag_UNSIGNED_FLAG) != 0 }
	require.True(t, unsigned(res.Fields[0]))
	require.True(t, unsigned(res.Fields[1]))
	require.True(t, unsigned(res.Fields[2]))
	require.False(t, unsigned(res.Fields[3]))
}
