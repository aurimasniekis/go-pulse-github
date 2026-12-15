package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aurimasniekis/go-pulse-github/migrations"
)

var sweepNow = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

var sweepPolicy = RetentionPolicy{Published: 7 * 24 * time.Hour, InboxProcessed: 3 * 24 * time.Hour,
	Observations: 35 * 24 * time.Hour}

// legacySweep is the v0.1.0 sweep: every statement in one transaction. The batched sweep must delete the same rows.
func legacySweep(ctx context.Context, d *DB, now time.Time, p RetentionPolicy) (SweepResult, error) {
	var r SweepResult
	err := d.Tx(ctx, func(tx *Tx) error {
		res, err := tx.exec(ctx, `DELETE FROM outbox WHERE state = 'published' AND published_at < ?`, ms(now.Add(-p.Published)))
		if err != nil {
			return err
		}
		r.Outbox, _ = res.RowsAffected()
		res, err = tx.exec(ctx, `UPDATE webhook_inbox SET body = NULL WHERE state IN ('processed', 'unrouted')
			AND body IS NOT NULL AND processed_at < ?`, ms(now.Add(-p.InboxProcessed)))
		if err != nil {
			return err
		}
		r.InboxBodies, _ = res.RowsAffected()
		res, err = tx.exec(ctx, `DELETE FROM webhook_inbox WHERE state IN ('processed', 'unrouted') AND body IS NULL
			AND processed_at < ?`, ms(now.Add(-p.Observations)))
		if err != nil {
			return err
		}
		r.InboxDeleted, _ = res.RowsAffected()
		res, err = tx.exec(ctx, `DELETE FROM observations WHERE created_at < ? AND NOT EXISTS
			(SELECT 1 FROM outbox o WHERE o.observation_id = observations.observation_id)`, ms(now.Add(-p.Observations)))
		if err != nil {
			return err
		}
		r.Observations, _ = res.RowsAffected()
		res, err = tx.exec(ctx, `DELETE FROM enrichment_jobs WHERE (state != 'pending' AND updated_at < ?)
			OR (state = 'pending' AND created_at < ?)`, ms(now.Add(-p.Published)), ms(now.Add(-p.Published)))
		if err != nil {
			return err
		}
		r.Enrichment, _ = res.RowsAffected()
		res, err = tx.exec(ctx, `DELETE FROM coverage_gaps WHERE detected_at < ?`, ms(now.Add(-p.Observations)))
		if err != nil {
			return err
		}
		r.CoverageGaps, _ = res.RowsAffected()
		return nil
	})
	return r, err
}

// seedRetention fills every swept table with a deterministic mix of states and ages around the retention cut-offs.
func seedRetention(t *testing.T, d *DB, seed uint64, inbox, obs int) {
	t.Helper()
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(seed, seed))
	age := func() int64 { return ms(sweepNow.Add(-time.Duration(rng.Int64N(int64(60 * 24 * time.Hour))))) }
	pick := func(s ...string) string { return s[rng.IntN(len(s))] }
	err := d.Tx(ctx, func(tx *Tx) error {
		for i := 1; i <= inbox; i++ {
			state := pick("pending", "processed", "processed", "unrouted", "quarantined")
			var processed, body any
			if state != "pending" {
				processed = age()
			}
			if rng.IntN(2) == 0 {
				body = []byte("{}")
			}
			if _, err := tx.exec(ctx, `INSERT INTO webhook_inbox (id, delivery_id, event, body, body_size, body_sha256,
				received_at, state, processed_at) VALUES (?, ?, 'e', ?, 2, '', ?, ?, ?)`,
				i, fmt.Sprintf("d%d", i), body, age(), state, processed); err != nil {
				return err
			}
		}
		for i := 1; i <= obs; i++ {
			id := fmt.Sprintf("o%d", i)
			var inboxID any
			if inbox > 0 && rng.IntN(4) != 0 {
				inboxID = 1 + rng.IntN(inbox)
			}
			if _, err := tx.exec(ctx, `INSERT INTO observations (observation_id, source, dedup_key, event, action,
				observed_at, mode, inbox_id, created_at) VALUES (?, 'webhook', ?, 'e', 'a', 0, 'live', ?, ?)`,
				id, id, inboxID, age()); err != nil {
				return err
			}
			for _, acct := range []string{"a", "b"}[:rng.IntN(3)%2+rng.IntN(2)] {
				if _, err := tx.exec(ctx, `INSERT INTO observation_routes (observation_id, account_key) VALUES (?, ?)`,
					id, acct); err != nil {
					return err
				}
				if rng.IntN(3) == 0 {
					continue // the outbox row was swept earlier, the route remains
				}
				state := pick("pending", "published", "published", "quarantined")
				var published any
				if state == "published" {
					published = age()
				}
				if _, err := tx.exec(ctx, `INSERT INTO outbox (publication_id, observation_id, account_key, subject,
					ce_type, ce_time, time_basis, payload, state, created_at, published_at)
					VALUES (?, ?, ?, 's', 't', 0, 'observed', x'00', ?, ?, ?)`,
					"p"+id+acct, id, acct, state, age(), published); err != nil {
					return err
				}
			}
			if rng.IntN(3) == 0 {
				if _, err := tx.exec(ctx, `INSERT INTO enrichment_jobs (observation_id, account_key, kind, url, state,
					created_at, updated_at) VALUES (?, 'a', 'k', 'u', ?, ?, ?)`,
					id, pick("pending", "done", "failed", "skipped"), age(), age()); err != nil {
					return err
				}
			}
			if rng.IntN(10) == 0 {
				if _, err := tx.exec(ctx, `INSERT INTO coverage_gaps (account_key, collector, feed, kind, detected_at)
					VALUES ('a', 'c', 'f', 'k', ?)`, age()); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// snapshot lists the rows the sweep can touch, in a stable order.
func snapshot(t *testing.T, d *DB) string {
	t.Helper()
	var b strings.Builder
	for _, q := range []string{
		`SELECT 'inbox', id, body IS NULL FROM webhook_inbox ORDER BY id`,
		`SELECT 'obs', observation_id, COALESCE(inbox_id, -1) FROM observations ORDER BY observation_id`,
		`SELECT 'route', observation_id, account_key FROM observation_routes ORDER BY 2, 3`,
		`SELECT 'outbox', publication_id, state FROM outbox ORDER BY seq`,
		`SELECT 'enrich', id, state FROM enrichment_jobs ORDER BY id`,
		`SELECT 'gap', id, kind FROM coverage_gaps ORDER BY id`,
	} {
		for _, r := range queryStrings(t, d, q, 3) {
			fmt.Fprintf(&b, "%s\n", strings.Join(r, " "))
		}
	}
	return b.String()
}

// queryStrings returns the rows of q, each as cols strings.
func queryStrings(t *testing.T, d *DB, q string, cols int, args ...any) [][]string {
	t.Helper()
	rows, err := d.r.QueryContext(context.Background(), q, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out [][]string
	for rows.Next() {
		r := make([]string, cols)
		ptrs := make([]any, cols)
		for i := range r {
			ptrs[i] = &r[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func count(t *testing.T, d *DB, q string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := d.r.QueryRowContext(context.Background(), q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A batched sweep over a backlog of many batches deletes exactly the rows the single-transaction sweep deleted, and
// the foreign-key actions (SET NULL on observations.inbox_id, CASCADE to observation_routes) still apply.
func TestSweepBatchedMatchesLegacy(t *testing.T) {
	ctx := context.Background()
	for _, batch := range []int{1, 37, DefaultSweepBatch} {
		t.Run(fmt.Sprint(batch), func(t *testing.T) {
			legacy, batched := open(t), open(t)
			inbox, obs := 3000, 3000
			switch batch {
			case 1:
				inbox, obs = 100, 100 // one row per transaction: keep the pauses short
			case 37:
				inbox, obs = 1000, 1000
			}
			seedRetention(t, legacy, 42, inbox, obs)
			seedRetention(t, batched, 42, inbox, obs)
			before := snapshot(t, batched)
			want, err := legacySweep(ctx, legacy, sweepNow, sweepPolicy)
			if err != nil {
				t.Fatal(err)
			}
			p := sweepPolicy
			p.BatchSize = batch
			got, err := batched.Sweep(ctx, sweepNow, p)
			if err != nil {
				t.Fatal(err)
			}
			if snapshot(t, batched) != snapshot(t, legacy) {
				t.Fatal("batched sweep left different rows than the single-transaction sweep")
			}
			if snapshot(t, batched) == before {
				t.Fatal("seed data had nothing to sweep")
			}
			n := got.Batches
			got.Batches = 0
			if got != want {
				t.Fatalf("counts %+v, legacy %+v", got, want)
			}
			if batch < DefaultSweepBatch && n <= 2*len(sweepSteps) {
				t.Fatalf("backlog took only %d batches", n)
			}
			for name, v := range map[string]int64{"inbox": want.InboxDeleted, "bodies": want.InboxBodies,
				"outbox": want.Outbox, "observations": want.Observations} {
				if v == 0 {
					t.Fatalf("seed data swept no %s", name)
				}
			}
			if dangling := count(t, batched, `SELECT COUNT(*) FROM observations o WHERE inbox_id IS NOT NULL
				AND NOT EXISTS (SELECT 1 FROM webhook_inbox i WHERE i.id = o.inbox_id)`); dangling != 0 {
				t.Fatalf("%d observations point at deleted deliveries", dangling)
			}
			if orphans := count(t, batched, `SELECT COUNT(*) FROM observation_routes r WHERE NOT EXISTS
				(SELECT 1 FROM observations o WHERE o.observation_id = r.observation_id)`); orphans != 0 {
				t.Fatalf("%d routes outlived their observation", orphans)
			}
			// A second sweep finds nothing left.
			again, err := batched.Sweep(ctx, sweepNow, p)
			if err != nil {
				t.Fatal(err)
			}
			again.Batches = 0
			if again != (SweepResult{}) {
				t.Fatalf("second sweep %+v", again)
			}
		})
	}
}

// seedBacklog adds n processed, bodiless deliveries past retention and perDelivery recent observations for each.
func seedBacklog(t *testing.T, d *DB, n, perDelivery int) {
	t.Helper()
	ctx := context.Background()
	old, recent := ms(sweepNow.Add(-40*24*time.Hour)), ms(sweepNow.Add(-time.Hour))
	err := d.Tx(ctx, func(tx *Tx) error {
		if _, err := tx.exec(ctx, `WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ?)
			INSERT INTO webhook_inbox (id, delivery_id, event, body, body_size, body_sha256, received_at, state, processed_at)
			SELECT x, 'd' || x, 'e', NULL, 0, '', ?, 'processed', ? FROM c`, n, old, old); err != nil {
			return err
		}
		_, err := tx.exec(ctx, `WITH RECURSIVE c(x) AS (SELECT 0 UNION ALL SELECT x + 1 FROM c WHERE x < ? - 1)
			INSERT INTO observations (observation_id, source, dedup_key, event, action, observed_at, mode, inbox_id, created_at)
			SELECT 'o' || x, 'webhook', 'o' || x, 'e', 'a', 0, 'live', 1 + x / ?, ? FROM c`, n*perDelivery, perDelivery, recent)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

// The quadratic case behind the admission outage: deleting deliveries that many observations reference. With the
// observations_inbox index this takes well under a second outside the race detector, not minutes.
func TestSweepBacklogIsFast(t *testing.T) {
	db := open(t)
	seedBacklog(t, db, 20000, 5)
	start := time.Now()
	r, err := db.Sweep(context.Background(), sweepNow, sweepPolicy)
	took := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("swept %d deliveries referenced by 100000 observations in %s (%d batches)", r.InboxDeleted, took, r.Batches)
	if r.InboxDeleted != 20000 || r.Observations != 0 {
		t.Fatalf("result %+v", r)
	}
	if n := count(t, db, `SELECT COUNT(*) FROM observations WHERE inbox_id IS NOT NULL`); n != 0 {
		t.Fatalf("%d observations still reference deleted deliveries", n)
	}
	limit := 30 * time.Second
	if raceEnabled {
		limit = 3 * time.Minute
	}
	if took > limit {
		t.Fatalf("sweep took %s, limit %s", took, limit)
	}
}

// Other writers (here the storage guard's heartbeat) get the write lock between batches instead of waiting for the
// whole sweep.
func TestSweepYieldsWriter(t *testing.T) {
	db := open(t)
	ctx := context.Background()
	if err := db.WriteInstance(ctx, "test", "dev", sweepNow); err != nil {
		t.Fatal(err)
	}
	seedBacklog(t, db, 20000, 1)
	var sweeping atomic.Bool
	sweeping.Store(true)
	done := make(chan struct{})
	var during atomic.Int64
	var slowest atomic.Int64
	go func() {
		defer close(done)
		for sweeping.Load() {
			start := time.Now()
			hctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := db.Heartbeat(hctx, time.Now())
			cancel()
			if err != nil {
				t.Errorf("heartbeat during sweep: %v", err)
				return
			}
			if d := time.Since(start); int64(d) > slowest.Load() {
				slowest.Store(int64(d))
			}
			if sweeping.Load() {
				during.Add(1)
			}
		}
	}()
	r, err := db.Sweep(ctx, sweepNow, RetentionPolicy{Published: time.Hour, InboxProcessed: time.Hour,
		Observations: time.Hour, BatchSize: 100})
	sweeping.Store(false)
	<-done
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d heartbeats during %d batches, slowest %s", during.Load(), r.Batches, time.Duration(slowest.Load()))
	if r.InboxDeleted != 20000 || r.Batches < 200 {
		t.Fatalf("result %+v", r)
	}
	if during.Load() < 10 {
		t.Fatalf("only %d heartbeats committed during the sweep", during.Load())
	}
}

// Cancelling stops the sweep between batches; committed batches stay deleted and the next sweep finishes the work.
func TestSweepHonoursCancellation(t *testing.T) {
	db := open(t)
	seedBacklog(t, db, 100, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	batches := 0
	db.afterSweepBatch = func() {
		if batches++; batches == 5 { // outbox and inbox_bodies take one empty batch each, then three inbox batches
			cancel()
		}
	}
	p := RetentionPolicy{Published: time.Hour, InboxProcessed: time.Hour, Observations: time.Hour, BatchSize: 10}
	r, err := db.Sweep(ctx, sweepNow, p)
	if !errors.Is(err, context.Canceled) || r.InboxDeleted != 30 {
		t.Fatalf("cancelled sweep %+v %v", r, err)
	}
	if n := count(t, db, `SELECT COUNT(*) FROM webhook_inbox`); n != 70 {
		t.Fatalf("%d deliveries left, want 70", n)
	}
	db.afterSweepBatch = nil
	if r, err := db.Sweep(context.Background(), sweepNow, p); err != nil || r.InboxDeleted != 70 {
		t.Fatalf("resumed sweep %+v %v", r, err)
	}
}

func indexNames(t *testing.T, d *DB) []string {
	t.Helper()
	var names []string
	for _, r := range queryStrings(t, d, `SELECT name FROM sqlite_master WHERE type = 'index' AND name IN
		('observations_inbox', 'webhook_inbox_body_expiry', 'webhook_inbox_expired') ORDER BY name`, 1) {
		names = append(names, r[0])
	}
	return names
}

// The retention indexes apply on a fresh database and on one where an operator already created observations_inbox
// by hand.
func TestRetentionIndexMigration(t *testing.T) {
	want := []string{"observations_inbox", "webhook_inbox_body_expiry", "webhook_inbox_expired"}
	if got := indexNames(t, open(t)); !slices.Equal(got, want) {
		t.Fatalf("fresh database indexes %v", got)
	}

	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	raw, err := sql.Open("sqlite", dsn(path, false))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, `CREATE TABLE schema_migrations (version TEXT PRIMARY KEY, applied_at INTEGER NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	names, _ := fs.Glob(migrations.FS, "000[1-3]_*.sql")
	slices.Sort(names)
	for _, name := range names {
		body, _ := migrations.FS.ReadFile(name)
		if _, err := raw.ExecContext(ctx, string(body)); err != nil {
			t.Fatal(name, err)
		}
		if _, err := raw.ExecContext(ctx, `INSERT INTO schema_migrations VALUES (?, 0)`, strings.TrimSuffix(name, ".sql")); err != nil {
			t.Fatal(err)
		}
	}
	// The stopgap an operator may run on a live v0.1.0 database.
	if _, err := raw.ExecContext(ctx, `CREATE INDEX observations_inbox ON observations(inbox_id)`); err != nil {
		t.Fatal(err)
	}
	_ = raw.Close()
	db, err := Open(ctx, path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if v, err := db.SchemaVersion(ctx); err != nil || v != "0004_retention_indexes" {
		t.Fatalf("schema %q %v", v, err)
	}
	if got := indexNames(t, db); !slices.Equal(got, want) {
		t.Fatalf("upgraded database indexes %v", got)
	}
}

func queryPlan(t *testing.T, d *DB, q string, args ...any) string {
	t.Helper()
	var lines []string
	for _, r := range queryStrings(t, d, "EXPLAIN QUERY PLAN "+q, 4, args...) {
		lines = append(lines, r[3])
	}
	return strings.Join(lines, "; ")
}

// Every retention statement, and the child-table lookups its foreign-key actions make, uses an index rather than a
// scan of the table it deletes from.
func TestSweepQueryPlans(t *testing.T) {
	db := open(t)
	p := sweepPolicy
	want := map[string][]string{
		"outbox":       {"INDEX outbox_published (state=? AND published_at<?)"},
		"inbox_bodies": {"INDEX webhook_inbox_body_expiry (state=? AND processed_at<?)"},
		// The delete plan includes the ON DELETE SET NULL action on observations.
		"inbox": {"INDEX webhook_inbox_expired (state=? AND processed_at<?)",
			"SEARCH observations USING COVERING INDEX observations_inbox (inbox_id=?)"},
		// NOT EXISTS on the outbox, then ON DELETE CASCADE on observation_routes.
		"observations": {"INDEX observations_created (created_at<?)", "SEARCH o USING COVERING INDEX",
			"SEARCH observation_routes USING PRIMARY KEY (observation_id=?)"},
		"enrichment":    nil, // a scan in id order, ended by LIMIT; see the comment in retention.go
		"coverage_gaps": {"INDEX coverage_gaps_detected (detected_at<?)"},
	}
	for _, st := range sweepSteps {
		plan := queryPlan(t, db, st.query, append(st.args(sweepNow, p), 1)...)
		t.Logf("%s: %s", st.name, plan)
		for _, w := range want[st.name] {
			if !strings.Contains(plan, w) {
				t.Errorf("%s plan lacks %q: %s", st.name, w, plan)
			}
		}
		if st.name != "enrichment" && strings.Contains(plan, "SCAN ") {
			t.Errorf("%s plan scans a table: %s", st.name, plan)
		}
	}
	// The lookups SQLite makes for the foreign-key actions when a parent row is deleted.
	for q, w := range map[string]string{
		`UPDATE observations SET inbox_id = NULL WHERE inbox_id = ?`: "SEARCH observations USING COVERING INDEX observations_inbox (inbox_id=?)",
		`DELETE FROM observation_routes WHERE observation_id = ?`:    "SEARCH observation_routes USING PRIMARY KEY (observation_id=?)",
	} {
		plan := queryPlan(t, db, q, 1)
		t.Logf("fk %s: %s", q, plan)
		if !strings.Contains(plan, w) {
			t.Errorf("plan for %q lacks %q: %s", q, w, plan)
		}
	}
}
