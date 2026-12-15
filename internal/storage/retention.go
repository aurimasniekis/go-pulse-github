package storage

import (
	"context"
	"fmt"
	"os"
	"time"
)

// RetentionPolicy bounds how long completed records are kept.
type RetentionPolicy struct {
	Published      time.Duration
	InboxProcessed time.Duration
	Observations   time.Duration
	// BatchSize is the most rows one sweep transaction touches; zero means DefaultSweepBatch.
	BatchSize int
}

// DefaultSweepBatch is the default number of rows the retention sweep deletes or updates per write transaction.
const DefaultSweepBatch = 2000

// sweepPause is how long the sweep leaves the writer free between batches, so webhook admission, the storage guard
// and the collectors can commit while a large backlog is being swept.
const sweepPause = 5 * time.Millisecond

// SweepResult counts deleted rows.
type SweepResult struct {
	Outbox       int64
	InboxBodies  int64
	InboxDeleted int64
	Observations int64
	Enrichment   int64
	CoverageGaps int64
	// Batches is the number of write transactions the sweep committed.
	Batches int
}

// sweepStep is one retention statement. Its query selects the rowids of at most one batch (the last placeholder is
// the LIMIT); the sweep repeats it until a batch comes back short.
type sweepStep struct {
	name  string
	query string
	args  func(now time.Time, p RetentionPolicy) []any
	count func(r *SweepResult) *int64
}

// sweepSteps run in this order, each to completion before the next, as the single-transaction sweep did: outbox rows
// go before the observations they keep alive, and inbox bodies are dropped before bodiless rows are deleted.
var sweepSteps = []sweepStep{
	{
		name: "outbox",
		query: `DELETE FROM outbox WHERE seq IN (SELECT seq FROM outbox WHERE state = 'published' AND published_at < ?
			LIMIT ?)`,
		args:  func(now time.Time, p RetentionPolicy) []any { return []any{ms(now.Add(-p.Published))} },
		count: func(r *SweepResult) *int64 { return &r.Outbox },
	},
	{
		// Unrouted deliveries follow the same retention as processed ones: they keep their body (for a requeue after
		// routing changes) only as long as a processed delivery would.
		name: "inbox_bodies",
		query: `UPDATE webhook_inbox SET body = NULL WHERE id IN (SELECT id FROM webhook_inbox
			WHERE state IN ('processed', 'unrouted') AND body IS NOT NULL AND processed_at < ? LIMIT ?)`,
		args:  func(now time.Time, p RetentionPolicy) []any { return []any{ms(now.Add(-p.InboxProcessed))} },
		count: func(r *SweepResult) *int64 { return &r.InboxBodies },
	},
	{
		// ON DELETE SET NULL clears observations.inbox_id in the same statement, through observations_inbox.
		name: "inbox",
		query: `DELETE FROM webhook_inbox WHERE id IN (SELECT id FROM webhook_inbox
			WHERE state IN ('processed', 'unrouted') AND body IS NULL AND processed_at < ? LIMIT ?)`,
		args:  func(now time.Time, p RetentionPolicy) []any { return []any{ms(now.Add(-p.Observations))} },
		count: func(r *SweepResult) *int64 { return &r.InboxDeleted },
	},
	{
		// ON DELETE CASCADE removes the observation_routes rows (their primary key starts with observation_id).
		name: "observations",
		query: `DELETE FROM observations WHERE rowid IN (SELECT rowid FROM observations WHERE created_at < ? AND NOT EXISTS
			(SELECT 1 FROM outbox o WHERE o.observation_id = observations.observation_id) LIMIT ?)`,
		args:  func(now time.Time, p RetentionPolicy) []any { return []any{ms(now.Add(-p.Observations))} },
		count: func(r *SweepResult) *int64 { return &r.Observations },
	},
	{
		// Pending jobs expire too: enrichment describes current state, so a fetch delayed past retention by a spent
		// budget is no longer worth making, and the queue must not grow without bound. No index: the table holds one
		// retention period of jobs, and the scan runs in id (creation) order, so expired jobs come first and LIMIT
		// ends it early.
		name: "enrichment",
		query: `DELETE FROM enrichment_jobs WHERE id IN (SELECT id FROM enrichment_jobs
			WHERE (state != 'pending' AND updated_at < ?) OR (state = 'pending' AND created_at < ?) LIMIT ?)`,
		args: func(now time.Time, p RetentionPolicy) []any {
			return []any{ms(now.Add(-p.Published)), ms(now.Add(-p.Published))}
		},
		count: func(r *SweepResult) *int64 { return &r.Enrichment },
	},
	{
		name:  "coverage_gaps",
		query: `DELETE FROM coverage_gaps WHERE id IN (SELECT id FROM coverage_gaps WHERE detected_at < ? LIMIT ?)`,
		args:  func(now time.Time, p RetentionPolicy) []any { return []any{ms(now.Add(-p.Observations))} },
		count: func(r *SweepResult) *int64 { return &r.CoverageGaps },
	},
}

// Sweep deletes completed records past retention. Pending and quarantined records are never touched. Observation
// dedup keys must outlive the longest source re-read window (the Events API keeps 30 days), or old activity could be
// re-published as new after a long outage.
//
// Each batch of at most p.BatchSize rows is its own short write transaction, and the writer is released between
// batches, so a large backlog never holds the single SQLite writer for long. Every row is judged on its own (the
// foreign-key actions run inside the statement that deletes the parent), so a sweep stopped between batches leaves a
// consistent database and the next sweep carries on. Cancelling ctx stops the sweep between batches; the result then
// counts what was already committed.
func (d *DB) Sweep(ctx context.Context, now time.Time, p RetentionPolicy) (SweepResult, error) {
	var r SweepResult
	batch := p.BatchSize
	if batch <= 0 {
		batch = DefaultSweepBatch
	}
	for _, st := range sweepSteps {
		args := append(st.args(now, p), batch)
		for {
			if err := ctx.Err(); err != nil {
				return r, err
			}
			var n int64
			err := d.Tx(ctx, func(tx *Tx) error {
				res, err := tx.exec(ctx, st.query, args...)
				if err != nil {
					return err
				}
				n, err = res.RowsAffected()
				return err
			})
			if err != nil {
				return r, fmt.Errorf("sweep %s: %w", st.name, err)
			}
			r.Batches++
			*st.count(&r) += n
			if d.afterSweepBatch != nil {
				d.afterSweepBatch()
			}
			if n < int64(batch) {
				break
			}
			// Leave the writer free for a moment: database/sql hands the released connection to a waiting caller.
			t := time.NewTimer(sweepPause)
			select {
			case <-ctx.Done():
				t.Stop()
				return r, ctx.Err()
			case <-t.C:
			}
		}
	}
	if d.w != nil {
		_, _ = d.w.ExecContext(ctx, "PRAGMA wal_checkpoint(PASSIVE)")
	}
	return r, nil
}

// WriteInstance records the running process for diagnostics.
func (d *DB) WriteInstance(ctx context.Context, holder, version string, now time.Time) error {
	host, _ := os.Hostname()
	return d.Tx(ctx, func(tx *Tx) error {
		_, err := tx.exec(ctx, `INSERT INTO instance (id, holder, pid, hostname, version, started_at, heartbeat_at)
			VALUES (1, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO UPDATE SET holder = excluded.holder, pid = excluded.pid,
			hostname = excluded.hostname, version = excluded.version, started_at = excluded.started_at,
			heartbeat_at = excluded.heartbeat_at`, holder, os.Getpid(), host, version, ms(now), ms(now))
		return err
	})
}

// Heartbeat updates the instance heartbeat. It doubles as a periodic write probe for readiness.
func (d *DB) Heartbeat(ctx context.Context, now time.Time) error {
	return d.Tx(ctx, func(tx *Tx) error {
		_, err := tx.exec(ctx, `UPDATE instance SET heartbeat_at = ? WHERE id = 1`, ms(now))
		return err
	})
}
