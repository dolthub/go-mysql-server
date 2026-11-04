package sql

import (
	"fmt"
	"testing"

	"github.com/dolthub/vitess/go/mysql"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSQLErrorCast(t *testing.T) {
	integerRangeErr := ErrIntegerOutOfRange.New("BIGINT UNSIGNED", "(value + 1)")
	assert.Equal(t, "BIGINT UNSIGNED value is out of range in '(value + 1)'", integerRangeErr.Error())

	tests := []struct {
		err      error
		code     int
		sqlState string
	}{
		{ErrTableNotFound.New("table not found err"), mysql.ERNoSuchTable, ""},
		{integerRangeErr, mysql.ERDataOutOfRange, mysql.SSDataOutOfRange},
		{ErrPrivilegeCheckFailed.New("'attacker'@'%'"), 1142, "42000"},
		{ErrInvalidType.New("unhandled mysql error"), mysql.ERUnknownError, ""},
		{fmt.Errorf("generic error"), mysql.ERUnknownError, ""},
		{nil, mysql.ERUnknownError, ""},
		{ErrGeneratedColumnValue.New("g", "t0"), 3105, "HY000"},
		{err: ErrUnsupportedPreparedStatement.New(), code: 1295, sqlState: "HY000"},
		{ErrSyntaxError.New("syntax error"), mysql.ERParseError, mysql.SSClientError},
		{ErrStarUnsupported.New(), mysql.ERParseError, mysql.SSClientError},
	}

	for _, test := range tests {
		var nilErr *mysql.SQLError = nil
		t.Run(fmt.Sprintf("%v %v", test.err, test.code), func(t *testing.T) {
			err := CastSQLError(test.err)
			if err != nil {
				require.Error(t, err)
				assert.Equal(t, err.Number(), test.code)
				if test.sqlState != "" {
					assert.Equal(t, test.sqlState, err.SQLState())
				}
			} else {
				assert.Equal(t, err, nilErr)
			}
		})
	}
}

func TestWrappedInsertError(t *testing.T) {
	tests := []struct {
		err             error
		expectedErrStrs []string
	}{
		{
			err: ErrInvalidType.New("unhandled mysql error"),
			expectedErrStrs: []string{
				"TestWrappedInsertError",              // contains stack trace from this method
				"invalid type: unhandled mysql error", // contains the wrapped error
			},
		},
		{
			err: fmt.Errorf("generic error"),
			expectedErrStrs: []string{
				"generic error", // contains the wrapped error
			},
		},
	}

	for _, test := range tests {
		t.Run(fmt.Sprintf("%v", test.err), func(t *testing.T) {
			r := Row{"a", "b"}
			err := NewWrappedInsertError(r, test.err)
			require.Error(t, err)
			extendedOutput := fmt.Sprintf("%+v", err)
			for _, expectedErrStr := range test.expectedErrStrs {
				assert.Contains(t, extendedOutput, expectedErrStr)
			}
		})
	}
}

func TestLengthErrorCast(t *testing.T) {
	lengthErr := ErrLengthBeyondLimit.New("long", "value")
	for _, err := range []error{
		lengthErr,
		NewWrappedInsertError(Row{1, "long"}, lengthErr),
		NewWrappedTypeConversionError("long", 1, lengthErr),
	} {
		cast := CastSQLError(err)
		require.Equal(t, mysql.ERDataTooLong, cast.Number())
		require.Equal(t, mysql.SSDataTooLong, cast.SQLState())
		require.Equal(t, "string 'long' is too large for column 'value'", cast.Message)
	}
}
