package triflestats

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

func TestStatsMongoFlushWritesOneOrderedBulk(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("256 metrics and six shared system buckets", func(mt *mtest.T) {
		cfg := DefaultConfig()
		cfg.Driver = NewMongoDriver(mt.Coll, JoinedFull)
		cfg.Granularities = []string{"1m", "1h", "1d", "1w", "1mo", "1y"}
		cfg.BufferDuration = 0
		mt.AddMockResponses(mtest.CreateSuccessResponse())

		at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		for i := 0; i < 256; i++ {
			if err := Track(context.Background(), cfg, fmt.Sprintf("metric_%d", i), at, map[string]any{"requests": 1}); err != nil {
				mt.Fatal(err)
			}
		}
		commands := mt.GetAllStartedEvents()
		if len(commands) != 1 || commands[0].CommandName != "update" || !commands[0].Command.Lookup("ordered").Boolean() {
			mt.Fatalf("expected one ordered update command, got %v", commands)
		}
		updates, err := commands[0].Command.Lookup("updates").Array().Values()
		if err != nil || len(updates) != 1542 {
			mt.Fatalf("expected 1542 updates, got %d (%v)", len(updates), err)
		}
		for _, value := range updates[1536:] {
			row := value.Document()
			key := row.Lookup("q", "key").StringValue()
			count := row.Lookup("u", "$inc", "data.count").Double()
			if !strings.HasPrefix(key, "__system__key__::") || count != 256 {
				mt.Fatalf("unexpected system counter %s %g", key, count)
			}
		}
	})
}

func TestStatsMongoCoalescesCompatibleIncrementsAroundSets(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	for _, aggregate := range []bool{true, false} {
		mt.Run(fmt.Sprintf("aggregate=%t", aggregate), func(mt *mtest.T) {
			cfg := DefaultConfig()
			cfg.Driver = NewMongoDriver(mt.Coll, JoinedFull)
			cfg.Granularities = []string{"1m", "1h"}
			cfg.BufferDuration = 0
			cfg.BufferAggregate = aggregate
			mt.AddMockResponses(mtest.CreateSuccessResponse())

			ctx := context.Background()
			at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			next := at.Add(time.Minute)
			for _, err := range []error{
				Track(ctx, cfg, "orders.v1", at, map[string]any{"n": 1.5}),
				Track(ctx, cfg, "payments", at, map[string]any{"n": 1}),
				Track(ctx, cfg, "orders.v1", next, map[string]any{"n": 2.5}, Untracked()),
				Assert(ctx, cfg, "orders.v1", next, map[string]any{"n": 10}),
				Track(ctx, cfg, "orders.v1", next, map[string]any{"n": 2}),
				cfg.FlushBuffer(),
			} {
				if err != nil {
					mt.Fatal(err)
				}
			}
			event := mt.GetStartedEvent()
			updates, err := event.Command.Lookup("updates").Array().Values()
			expected := 13
			if aggregate {
				expected = 12
			}
			if err != nil || len(updates) != expected {
				mt.Fatalf("expected %d updates, got %d (%v)", expected, len(updates), err)
			}

			var hourly []bson.Raw
			for _, row := range updates {
				update := row.Document()
				key := update.Lookup("q", "key").StringValue()
				if strings.HasPrefix(key, "orders.v1::1h::") {
					hourly = append(hourly, update.Lookup("u").Document())
				}
				if strings.HasPrefix(key, "__system__key__::1h::") {
					fields := update.Lookup("u", "$inc").Document()
					if fields.Lookup("data.count").Double() != 5 ||
						fields.Lookup("data.keys.orders%2Ev1").Double() != 3 ||
						fields.Lookup("data.keys.__untracked__").Double() != 1 ||
						fields.Lookup("data.keys.payments").Double() != 1 {
						mt.Fatalf("unexpected hourly counters: %v", fields)
					}
				}
			}
			first := 1.5
			if aggregate {
				first = 4
			}
			if hourly[0].Lookup("$inc", "data.n").Double() != first ||
				hourly[len(hourly)-2].Lookup("$set", "data.n").Int32() != 10 ||
				hourly[len(hourly)-1].Lookup("$inc", "data.n").Double() != 2 {
				mt.Fatalf("unexpected hourly metric updates: %v", hourly)
			}
		})
	}
}

func TestStatsSQLiteRollsBackMetricAndCounterTogether(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	driver := NewSQLiteDriver(db, "rollout_stats", JoinedFull)
	if err := driver.Setup(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER fail_second_bucket BEFORE INSERT ON rollout_stats
	    WHEN NEW.key LIKE 'orders::1h::%' BEGIN SELECT RAISE(ABORT, 'rejected hour'); END;`); err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	cfg.Driver = driver
	cfg.BufferEnabled = false
	cfg.Granularities = []string{"1m", "1h"}
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	if err := Track(ctx, cfg, "orders", at, map[string]any{"count": 1}); err == nil {
		t.Fatal("expected the hour write to fail")
	}
	var rows int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM rollout_stats").Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Fatalf("expected both the minute metric and its system counter to roll back, found %d rows", rows)
	}
}
