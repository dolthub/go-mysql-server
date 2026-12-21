// Copyright 2026 Dolthub, Inc.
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

package planbuilder

import (
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/mysql_db"
)

// defaultDatabase is where unqualified names resolve while binding: the session's current database, or the database of
// the view or trigger being bound. It also holds the revision that tables are read at when they don't name one, which
// a view read AS OF a revision passes on to the tables, views and procedures it reads.
type defaultDatabase struct {
	// db is the default database, without its privilege checks. It is nil when the default is the session's current
	// database and nothing has resolved it yet.
	db sql.Database
	// bound is true when db is the database of a view or trigger being bound, rather than the session's.
	bound bool
	asOf  interface{}
}

// withDefaultDatabase makes |db| the database that unqualified names resolve in, and |asOf| the revision that tables
// are read at when they don't name one, until |restore| is called.
func (b *Builder) withDefaultDatabase(db sql.Database, asOf interface{}) (restore func()) {
	outer := b.defaults
	b.defaults = defaultDatabase{db: unwrapPrivileged(db), bound: true, asOf: asOf}
	return func() { b.defaults = outer }
}

// SetDefaultDatabase makes |db| the database that unqualified names resolve in, in place of the session's current
// database, until the next Reset. Triggers are bound in their own database this way.
func (b *Builder) SetDefaultDatabase(db sql.Database) {
	b.withDefaultDatabase(db, nil)
}

// defaultDbName returns the name of the database that unqualified names resolve in, or "" if there is none. It doesn't
// resolve the database.
func (b *Builder) defaultDbName() string {
	if b.defaults.bound {
		return b.defaults.db.Name()
	}
	return b.ctx.GetCurrentDatabase()
}

// defaultDb returns the database that unqualified names resolve in. It is an error if there is none.
func (b *Builder) defaultDb() sql.Database {
	if b.defaults.db == nil {
		name := b.ctx.GetCurrentDatabase()
		if name == "" {
			b.handleErr(sql.ErrNoDatabaseSelected.New())
		}
		db, err := b.cat.Database(b.ctx, name)
		if err != nil {
			b.handleErr(err)
		}
		b.defaults.db = unwrapPrivileged(db)
	}
	return b.defaults.db
}

// tryDefaultDb is like defaultDb, but returns nil instead of an error when there is no default database or it can't be
// resolved.
func (b *Builder) tryDefaultDb() sql.Database {
	if b.defaults.db == nil {
		name := b.ctx.GetCurrentDatabase()
		if name == "" {
			return nil
		}
		db, err := b.cat.Database(b.ctx, name)
		if err != nil {
			return nil
		}
		b.defaults.db = unwrapPrivileged(db)
	}
	return b.defaults.db
}

// defaultAsOf returns the revision that tables are read at when they don't name one, or nil.
func (b *Builder) defaultAsOf() interface{} {
	return b.defaults.asOf
}

// isSchemaDb returns whether the default database supports schemas, as Doltgres databases do. It returns false if
// there is no default database.
func (b *Builder) isSchemaDb() bool {
	_, ok := b.tryDefaultDb().(sql.SchemaDatabase)
	return ok
}

func unwrapPrivileged(db sql.Database) sql.Database {
	if privilegedDatabase, ok := db.(mysql_db.PrivilegedDatabase); ok {
		return privilegedDatabase.Unwrap()
	}
	return db
}
