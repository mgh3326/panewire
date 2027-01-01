package panewire

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
)

// hubDatabaseURLEnv names the hub's database URL. When it is unset the hub
// keeps the SQLite inbox store; a mysql:// value selects MySQL (see
// docs/hub-mysql.md) and any other value is refused. The value carries a
// credential, so it is never logged or echoed in an error.
const hubDatabaseURLEnv = "PANEWIRE_HUB_DATABASE_URL"

const hubConnectTimeout = 10 * time.Second

// openLaneInboxStoreURL opens the hub store the database URL names. MySQL is
// the one database a URL may name: any other value is refused before a
// connection is made, never read as a SQLite path, and no error names it.
func openLaneInboxStoreURL(ctx context.Context, databaseURL string) (*laneInboxStore, error) {
	return openLaneInboxStoreMySQL(ctx, databaseURL)
}

// hubMigrationContext bounds one migration run. A migration may read whole
// history tables (the outbox migration builds partial indexes and copies owed
// rows, hk 5298), so it gets the start-up budget, not the connect one: a run
// cut off at the connect timeout rolls back and the next start repeats the
// same scan.
func hubMigrationContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, laneInboxStartupTimeout)
}

// errHubDatabaseURL deliberately carries no detail: driver parse errors can
// quote parts of the connection string.
var errHubDatabaseURL = errors.New("hub database URL is invalid")

// hubDatabaseErr is a driver error reduced to the failed step and, for a
// server error, its MySQL error number. Its text never holds user, host,
// database or password.
type hubDatabaseErr struct{ msg string }

func (e *hubDatabaseErr) Error() string { return e.msg }

// hubDatabaseError reduces err for printing. Connection errors from the
// drivers name the user, host and database, which this repository does not
// print.
func hubDatabaseError(step string, err error) error {
	var reduced *hubDatabaseErr
	if errors.As(err, &reduced) {
		return reduced
	}
	var certErr *hubMySQLCertError
	var myErr *mysql.MySQLError
	switch {
	case errors.As(err, &certErr):
		return &hubDatabaseErr{certErr.reduced(step)}
	case errors.As(err, &myErr):
		return &hubDatabaseErr{fmt.Sprintf("hub database %s failed: MySQL error %d", step, myErr.Number)}
	case errors.Is(err, context.DeadlineExceeded):
		return &hubDatabaseErr{fmt.Sprintf("hub database %s failed: timeout", step)}
	case errors.Is(err, context.Canceled):
		return &hubDatabaseErr{fmt.Sprintf("hub database %s failed: cancelled", step)}
	}
	// The error's type, never its text: a net.OpError's text holds the
	// server address.
	return &hubDatabaseErr{fmt.Sprintf("hub database %s failed (%T)", step, err)}
}

// hubConnector reduces every connect error, including the pool's reconnects in
// the middle of a store call, before database/sql returns it.
type hubConnector struct{ driver.Connector }

func (c hubConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, hubDatabaseError("connect", err)
	}
	return conn, nil
}
