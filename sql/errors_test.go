package sql

import (
	"fmt"
	"testing"

	"github.com/dolthub/vitess/go/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/internal/regex"
)

func TestSQLErrorCast(t *testing.T) {
	integerRangeErr := ErrIntegerOutOfRange.New("BIGINT UNSIGNED", "(value + 1)")
	assert.Equal(t, "BIGINT UNSIGNED value is out of range in '(value + 1)'", integerRangeErr.Error())
	dataTooLongErr := ErrDataTooLongForColumn.New("value", 1)
	assert.Equal(t, "Data too long for column 'value' at row 1", dataTooLongErr.Error())

	tests := []struct {
		err      error
		code     int
		sqlState string
	}{
		{ErrTableNotFound.New("table not found err"), mysql.ERNoSuchTable, ""},
		{integerRangeErr, mysql.ERDataOutOfRange, mysql.SSDataOutOfRange},
		{ErrPrivilegeCheckFailed.New("'attacker'@'%'"), 1142, "42000"},
		{ErrIllegalGISValue.New("NULL"), mysql.ERIllegalValueForType, "22007"},
		{ErrInvalidType.New("unhandled mysql error"), mysql.ERUnknownError, ""},
		{fmt.Errorf("generic error"), mysql.ERUnknownError, ""},
		{nil, mysql.ERUnknownError, ""},
		{ErrGeneratedColumnValue.New("g", "t0"), 3105, "HY000"},
		{ErrNonUpdatableTable.New("p", "UPDATE"), mysql.ERNonUpdateableTable, mysql.SSUnknownSQLState},
		{err: ErrUnsupportedPreparedStatement.New(), code: 1295, sqlState: "HY000"},
		{ErrSyntaxError.New("syntax error"), mysql.ERParseError, mysql.SSClientError},
		{ErrStarUnsupported.New(), mysql.ERParseError, mysql.SSClientError},
		{err: ErrLengthBeyondLimit.New("long", "varchar(2)"), code: mysql.ERDataTooLong, sqlState: mysql.SSDataTooLong},
		{err: dataTooLongErr, code: mysql.ERDataTooLong, sqlState: mysql.SSDataTooLong},
		{err: NewWrappedInsertError(Row{1, "long"}, dataTooLongErr), code: mysql.ERDataTooLong, sqlState: mysql.SSDataTooLong},
		{err: NewWrappedTypeConversionError("long", 1, "value", dataTooLongErr), code: mysql.ERDataTooLong, sqlState: mysql.SSDataTooLong},
		{err: ErrInTrigger.Wrap(ErrTableNotFound.New("t"), "trg"), code: mysql.ERNoSuchTable},
		{err: ErrInTrigger.Wrap(dataTooLongErr, "trg"), code: mysql.ERDataTooLong, sqlState: mysql.SSDataTooLong},
		{err: ErrInTrigger.Wrap(mysql.NewSQLError(mysql.ERDupEntry, mysql.SSConstraintViolation, "dup"), "trg"), code: mysql.ERDupEntry, sqlState: mysql.SSConstraintViolation},
		{err: ErrInTrigger.Wrap(fmt.Errorf("generic error"), "trg"), code: mysql.ERUnknownError},
		{err: regex.ErrTimeOut.New(), code: mysql.ERRegexpTimeOut, sqlState: mysql.SSUnknownSQLState},
		{err: regex.ErrStackOverflow.New(), code: mysql.ERRegexpStackOverflow, sqlState: mysql.SSUnknownSQLState},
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
