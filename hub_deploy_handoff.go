package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"time"
)

var (
	hubDeployOperationID   = regexp.MustCompile("^[a-f0-9]{16}$")
	errHubDeployCheckpoint = errors.New("operation stop checkpoint unavailable")
)

func validHubDeployPhase(phase string) bool {
	return phase == "forward" || phase == "rollback"
}

func (h *HubServer) captureDeployInstance(parent context.Context, operation string) error {
	if h.instanceID == "" {
		return errHubDeployCheckpoint
	}
	s := h.inbox.store
	ctx, cancel := s.op(parent)
	defer cancel()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var current string
	if err := tx.QueryRowContext(ctx, "SELECT instance_id FROM hub_running_instance WHERE slot = 'hub'").Scan(&current); err != nil || current != h.instanceID {
		return errHubDeployCheckpoint
	}
	insert := s.dialect.insertIgnore("INSERT INTO hub_deploy_operations (operation_id, instance_id, pinned) VALUES (?, ?, 0)", "operation_id")
	if _, err := tx.ExecContext(ctx, s.q(insert), operation, current); err != nil {
		return err
	}
	var captured string
	if err := tx.QueryRowContext(ctx, s.q("SELECT instance_id FROM hub_deploy_operations WHERE operation_id = ?"), operation).Scan(&captured); err != nil || captured != current {
		return errHubDeployCheckpoint
	}
	return tx.Commit()
}

func (s *laneInboxStore) pinDeployCheckpoint(parent context.Context, operation string) error {
	ctx, cancel := s.op(parent)
	defer cancel()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, s.q(`UPDATE hub_deploy_operations SET pinned = 1
		WHERE operation_id = ? AND pinned = 0 AND EXISTS (
			SELECT 1 FROM hub_stop_checkpoints WHERE instance_id = hub_deploy_operations.instance_id)`), operation); err != nil {
		return err
	}
	if _, err := s.readDeployCheckpoint(ctx, tx, operation); err != nil {
		return err
	}
	return tx.Commit()
}

type hubCheckpointQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *laneInboxStore) readDeployCheckpoint(ctx context.Context, q hubCheckpointQuery, operation string) ([]string, error) {
	var cohort string
	err := q.QueryRowContext(ctx, s.q(`SELECT c.cohort FROM hub_deploy_operations o
		JOIN hub_stop_checkpoints c ON c.instance_id = o.instance_id
		WHERE o.operation_id = ? AND o.pinned = 1`), operation).Scan(&cohort)
	var machines []string
	if err != nil || json.Unmarshal([]byte(cohort), &machines) != nil || machines == nil {
		return nil, errHubDeployCheckpoint
	}
	for _, machine := range machines {
		if !machineIDPattern.MatchString(machine) {
			return nil, errHubDeployCheckpoint
		}
	}
	return machines, ctx.Err()
}

func (s *laneInboxStore) saveInstanceCheckpoint(ctx context.Context, tx *sql.Tx, instance string, seen map[string]time.Time) error {
	machines := make([]string, 0, len(seen))
	for machine := range seen {
		machines = append(machines, machine)
	}
	slices.Sort(machines)
	cohort, err := json.Marshal(machines)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, s.q("INSERT INTO hub_stop_checkpoints (instance_id, cohort) VALUES (?, ?)"), instance, string(cohort))
	return err
}

// Only the stopped-host backup hook uses this command. It opens the existing
// store without migrations, so the dump still precedes candidate migrations.
func runHubPinStopCLI(args []string, stderr io.Writer) int {
	flags := flag.NewFlagSet("panewire hub pin-stop", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	operation := flags.String("operation", "", "deploy operation ID")
	inbox := flags.String("inbox-store", defaultHubInboxPath(), "existing SQLite store")
	if flags.Parse(args) != nil || flags.NArg() != 0 || !hubDeployOperationID.MatchString(*operation) {
		return writeHubCLIUsage(stderr, "hub pin-stop: invalid arguments", "Usage: panewire hub pin-stop --operation ID [--inbox-store PATH]")
	}
	ctx, cancel := context.WithTimeout(context.Background(), laneInboxOpTimeout)
	defer cancel()
	store, err := openHubCheckpointStore(ctx, os.Getenv(hubDatabaseURLEnv), *inbox)
	if err == nil {
		defer store.close()
		err = store.pinDeployCheckpoint(ctx, *operation)
	}
	if err != nil {
		fmt.Fprintln(stderr, "hub pin-stop: operation stop checkpoint unavailable")
		return ExitFailure
	}
	return ExitOK
}

func openHubCheckpointStore(ctx context.Context, databaseURL, inbox string) (*laneInboxStore, error) {
	if databaseURL != "" {
		// The store as it is: no migration runs here.
		config, err := hubMySQLConfig(databaseURL)
		if err != nil {
			return nil, err
		}
		db, err := openHubMySQL(ctx, config)
		if err != nil {
			return nil, err
		}
		db.SetMaxOpenConns(1)
		return newLaneInboxStore(db, dialectMySQL), nil
	}
	path, err := filepath.Abs(inbox)
	if err != nil {
		return nil, err
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=rw"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return newLaneInboxStore(db, dialectSQLite), nil
}
