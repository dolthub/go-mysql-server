// Copyright 2020-2021 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sql

// Function is a function defined by the user that can be applied in a SQL query.
type Function interface {
	// NewInstance returns a new instance of the function to evaluate against rows
	NewInstance(ctx *Context, exprs []Expression) (Expression, error)
	// FunctionName returns the name of this function
	FunctionName() string
	// isFunction is a private method to restrict implementations of Function
	isFunction()
}

// FunctionProvider is an interface that allows custom functions to be provided. It's usually (but not always)
// implemented by a DatabaseProvider.
type FunctionProvider interface {
	// Function returns the function with the name provided, case-insensitive. An empty |schema| asks only for functions
	// that don't belong to a database, such as built-in functions. When there is none, planbuilder asks again with the
	// database that the statement's unqualified names resolve in, which isn't always the session's current database. It
	// doesn't ask again when BuilderOverrides.FunctionProvider is set, as that provider resolves unqualified names itself.
	Function(ctx *Context, schema, name string) (Function, bool)
}

// AggregateCallResolver is implemented by a BuilderOverrides.FunctionProvider whose regular functions may share a name
// with an aggregate. Every such call is to the aggregate in MySQL.
type AggregateCallResolver interface {
	// CallsAggregate returns whether a call without an OVER clause to a name that IsAggregateFunc reports calls the
	// aggregate. `args` returns the call's arguments built as the arguments of a regular function, which are reused
	// when the call is not to the aggregate.
	CallsAggregate(ctx *Context, schema, name string, args func() []Expression) (bool, error)
}

// DistinctWindowFunctionValidator lets a resolved function expression validate DISTINCT window usage.
// Function providers that need dialect-specific validation must implement this interface on the
// FunctionExpression returned by Function.NewInstance, not on the provider or function definition.
type DistinctWindowFunctionValidator interface {
	FunctionExpression

	// ValidateDistinctWindow returns an engine-specific error for DISTINCT window usage after the
	// function expression has resolved its exact overload.
	ValidateDistinctWindow(schema, name string) error
}

type CreateFunc0Args func(ctx *Context) Expression
type CreateFunc1Args func(ctx *Context, e1 Expression) Expression
type CreateFunc2Args func(ctx *Context, e1, e2 Expression) Expression
type CreateFunc3Args func(ctx *Context, e1, e2, e3 Expression) Expression
type CreateFunc4Args func(ctx *Context, e1, e2, e3, e4 Expression) Expression
type CreateFunc5Args func(ctx *Context, e1, e2, e3, e4, e5 Expression) Expression
type CreateFunc6Args func(ctx *Context, e1, e2, e3, e4, e5, e6 Expression) Expression
type CreateFunc7Args func(ctx *Context, e1, e2, e3, e4, e5, e6, e7 Expression) Expression
type CreateFuncNArgs func(ctx *Context, args ...Expression) (Expression, error)

type (
	// Function0 is a function with 0 arguments.
	Function0 struct {
		Fn   CreateFunc0Args
		Name string
	}
	// Function1 is a function with 1 argument.
	Function1 struct {
		Fn   CreateFunc1Args
		Name string
	}
	// Function2 is a function with 2 arguments.
	Function2 struct {
		Fn   CreateFunc2Args
		Name string
	}
	// Function3 is a function with 3 arguments.
	Function3 struct {
		Fn   CreateFunc3Args
		Name string
	}
	// Function4 is a function with 4 arguments.
	Function4 struct {
		Fn   CreateFunc4Args
		Name string
	}
	// Function5 is a function with 5 arguments.
	Function5 struct {
		Fn   CreateFunc5Args
		Name string
	}
	// Function6 is a function with 6 arguments.
	Function6 struct {
		Fn   CreateFunc6Args
		Name string
	}
	// Function7 is a function with 7 arguments.
	Function7 struct {
		Fn   CreateFunc7Args
		Name string
	}
	// FunctionN is a function with variable number of arguments. This function
	// is expected to return ErrInvalidArgumentNumber if the arity does not
	// match, since the check has to be done in the implementation.
	FunctionN struct {
		Fn   CreateFuncNArgs
		Name string
	}
)

var _ Function = Function0{}
var _ Function = Function1{}
var _ Function = Function2{}
var _ Function = Function3{}
var _ Function = Function4{}
var _ Function = Function5{}
var _ Function = Function6{}
var _ Function = Function7{}
var _ Function = FunctionN{}

func NewFunction0(name string, fn func(ctx *Context) Expression) Function0 {
	return Function0{
		Name: name,
		Fn:   fn,
	}
}

// NewInstance implements the interface Function.
func (fn Function0) NewInstance(ctx *Context, exprs []Expression) (Expression, error) {
	if len(exprs) != 0 {
		return nil, ErrInvalidArgumentNumber.New(fn.Name, 0, len(exprs))
	}

	return fn.Fn(ctx), nil
}

// NewInstance implements the interface Function.
func (fn Function1) NewInstance(ctx *Context, exprs []Expression) (Expression, error) {
	if len(exprs) != 1 {
		return nil, ErrInvalidArgumentNumber.New(fn.Name, 1, len(exprs))
	}

	return fn.Fn(ctx, exprs[0]), nil
}

// NewInstance implements the interface Function.
func (fn Function2) NewInstance(ctx *Context, exprs []Expression) (Expression, error) {
	if len(exprs) != 2 {
		return nil, ErrInvalidArgumentNumber.New(fn.Name, 2, len(exprs))
	}

	return fn.Fn(ctx, exprs[0], exprs[1]), nil
}

// NewInstance implements the interface Function.
func (fn Function3) NewInstance(ctx *Context, exprs []Expression) (Expression, error) {
	if len(exprs) != 3 {
		return nil, ErrInvalidArgumentNumber.New(fn.Name, 3, len(exprs))
	}

	return fn.Fn(ctx, exprs[0], exprs[1], exprs[2]), nil
}

// NewInstance implements the interface Function.
func (fn Function4) NewInstance(ctx *Context, exprs []Expression) (Expression, error) {
	if len(exprs) != 4 {
		return nil, ErrInvalidArgumentNumber.New(fn.Name, 4, len(exprs))
	}

	return fn.Fn(ctx, exprs[0], exprs[1], exprs[2], exprs[3]), nil
}

// NewInstance implements the interface Function.
func (fn Function5) NewInstance(ctx *Context, exprs []Expression) (Expression, error) {
	if len(exprs) != 5 {
		return nil, ErrInvalidArgumentNumber.New(fn.Name, 5, len(exprs))
	}

	return fn.Fn(ctx, exprs[0], exprs[1], exprs[2], exprs[3], exprs[4]), nil
}

// NewInstance implements the interface Function.
func (fn Function6) NewInstance(ctx *Context, exprs []Expression) (Expression, error) {
	if len(exprs) != 6 {
		return nil, ErrInvalidArgumentNumber.New(fn.Name, 6, len(exprs))
	}

	return fn.Fn(ctx, exprs[0], exprs[1], exprs[2], exprs[3], exprs[4], exprs[5]), nil
}

// NewInstance implements the interface Function.
func (fn Function7) NewInstance(ctx *Context, exprs []Expression) (Expression, error) {
	if len(exprs) != 7 {
		return nil, ErrInvalidArgumentNumber.New(fn.Name, 7, len(exprs))
	}

	return fn.Fn(ctx, exprs[0], exprs[1], exprs[2], exprs[3], exprs[4], exprs[5], exprs[6]), nil
}

// NewInstance implements the interface Function.
func (fn FunctionN) NewInstance(ctx *Context, exprs []Expression) (Expression, error) {
	return fn.Fn(ctx, exprs...)
}

func (fn Function0) FunctionName() string { return fn.Name }
func (fn Function1) FunctionName() string { return fn.Name }
func (fn Function2) FunctionName() string { return fn.Name }
func (fn Function3) FunctionName() string { return fn.Name }
func (fn Function4) FunctionName() string { return fn.Name }
func (fn Function5) FunctionName() string { return fn.Name }
func (fn Function6) FunctionName() string { return fn.Name }
func (fn Function7) FunctionName() string { return fn.Name }
func (fn FunctionN) FunctionName() string { return fn.Name }

func (Function0) isFunction() {}
func (Function1) isFunction() {}
func (Function2) isFunction() {}
func (Function3) isFunction() {}
func (Function4) isFunction() {}
func (Function5) isFunction() {}
func (Function6) isFunction() {}
func (Function7) isFunction() {}
func (FunctionN) isFunction() {}

// UnsupportedFunctionStub is a marker interface for function stubs that are unsupported
type UnsupportedFunctionStub interface {
	IsUnsupported() bool
}

// FunctionExpression is an Expression that represents a function.
type FunctionExpression interface {
	Expression
	FunctionName() string
	Description() string
}

// ExtendedTableFunction is an extension for table function wrapper to access schema returned from functions.
type ExtendedTableFunction interface {
	// OutParametersSchema returns schema of output parameters including name and types.
	// It's nil, if there is no output parameter defined in the routine.
	OutParametersSchema() Schema
	// Unwrap converts record values to sql.Row (unwrapped) for routines with output parameters.
	// When a routine returns more than one output parameter, it becomes RECORD type, which the result
	// is a record value. It returns the given value in sql.Row without any changes for all other types.
	Unwrap(any) Row
}
