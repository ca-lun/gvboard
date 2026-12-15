package database_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"gvboard/internal/config"
	"gvboard/internal/database"
	"gvboard/internal/model"
	"gvboard/internal/testutil"
)

func TestIsRetryable(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{&mysql.MySQLError{Number: 1213}, true},
		{&mysql.MySQLError{Number: 1205}, true},
		{&mysql.MySQLError{Number: 1020}, true},
		{&mysql.MySQLError{Number: 1062}, false},
		{&pgconn.PgError{Code: "40001"}, true},
		{&pgconn.PgError{Code: "40P01"}, true},
		{&pgconn.PgError{Code: "23505"}, false},
		{fmt.Errorf("写入失败: %w", &mysql.MySQLError{Number: 1213}), true},
		{errors.New("deadlock"), false},
		{nil, false},
	}
	for _, c := range cases {
		if got := database.IsRetryable(c.err); got != c.want {
			t.Errorf("IsRetryable(%v) = %v，应为 %v", c.err, got, c.want)
		}
	}
}

func TestXactLock(t *testing.T) {
	for _, driver := range testutil.Drivers() {
		t.Run(driver, func(t *testing.T) {
			db := testutil.DB(t, driver)
			holding := make(chan struct{})
			release := make(chan struct{})
			acquired := make(chan time.Time, 1)
			errs := make(chan error, 2)
			go func() {
				errs <- db.Transaction(func(tx *gorm.DB) error {
					unlock, err := database.XactLock(tx, "test", 5*time.Second)
					if err != nil {
						return err
					}
					defer unlock()
					close(holding)
					<-release
					return nil
				})
			}()
			<-holding
			go func() {
				errs <- db.Transaction(func(tx *gorm.DB) error {
					unlock, err := database.XactLock(tx, "test", 5*time.Second)
					if err != nil {
						return err
					}
					acquired <- time.Now()
					unlock()
					return nil
				})
			}()
			select {
			case <-acquired:
				t.Fatal("锁被占用时不应获取成功")
			case <-time.After(300 * time.Millisecond):
			}
			released := time.Now()
			close(release)
			select {
			case at := <-acquired:
				if at.Before(released) {
					t.Fatal("应在释放后才获取到锁")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("释放后应能获取到锁")
			}
			for range 2 {
				if err := <-errs; err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestTransactionRetry(t *testing.T) {
	old := database.RetryBackoff
	database.RetryBackoff = func(int) time.Duration { return 0 }
	t.Cleanup(func() { database.RetryBackoff = old })
	deadlock := map[string]error{
		config.DriverMySQL:    &mysql.MySQLError{Number: 1213},
		config.DriverPostgres: &pgconn.PgError{Code: "40P01"},
	}
	for _, driver := range testutil.Drivers() {
		t.Run(driver, func(t *testing.T) {
			db := testutil.DB(t, driver)
			ctx := context.Background()
			count := func(name string) int64 {
				var n int64
				db.Model(&model.ServerGroup{}).Where("name = ?", name).Count(&n)
				return n
			}
			run := func(name string, attempts int, fail func(n int) error) (int, error) {
				calls := 0
				err := database.Transaction(ctx, db, attempts, func(tx *gorm.DB) error {
					calls++
					if err := tx.Create(&model.ServerGroup{Name: name}).Error; err != nil {
						return err
					}
					return fail(calls)
				})
				return calls, err
			}

			calls, err := run("retry-ok", 5, func(n int) error {
				if n < 3 {
					return deadlock[driver]
				}
				return nil
			})
			if err != nil || calls != 3 || count("retry-ok") != 1 {
				t.Errorf("前两次死锁应回滚并重做，第三次成功：调用 %d 次，%d 行，%v", calls, count("retry-ok"), err)
			}

			calls, err = run("retry-max", 3, func(int) error { return deadlock[driver] })
			if !database.IsRetryable(err) || calls != 3 || count("retry-max") != 0 {
				t.Errorf("达到次数上限应返回最后的错误且不留数据：调用 %d 次，%d 行，%v", calls, count("retry-max"), err)
			}

			other := errors.New("业务错误")
			calls, err = run("retry-other", 5, func(int) error { return other })
			if !errors.Is(err, other) || calls != 1 || count("retry-other") != 0 {
				t.Errorf("非并发冲突的错误不应重做：调用 %d 次，%v", calls, err)
			}
		})
	}
}

func TestLockedTransactionCommitBeforeUnlock(t *testing.T) {
	for _, driver := range testutil.Drivers() {
		t.Run(driver, func(t *testing.T) {
			db := testutil.DB(t, driver)
			ctx := context.Background()

			// 准备同一条 v2_subscription，模拟 Stat() 先 SELECT 再 ON DUPLICATE KEY UPDATE 同一 v2_stat_user 行。
			sub := model.Subscription{UserID: 1001, UUID: "lock-test-uuid", Token: "lock-test-tok", IsPrimary: 1}
			if err := db.Create(&sub).Error; err != nil {
				t.Fatal(err)
			}
			const (
				workers = 10
				rounds  = 5
				deltaU  = int64(100)
				deltaD  = int64(250)
			)
			recordAt := int64(1765728000)

			var wg sync.WaitGroup
			errCh := make(chan error, workers*rounds)
			for range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range rounds {
						// attempts=1 不允许重试：若 RELEASE_LOCK 早于 COMMIT，MariaDB 11.8 会触发 ER_CHECKREAD (1020)
						err := database.LockedTransaction(ctx, db, "stat_test", 10*time.Second, 1, func(tx *gorm.DB) error {
							var got model.Subscription
							if err := tx.Select("id, user_id").Where("id = ?", sub.ID).Take(&got).Error; err != nil {
								return err
							}
							subID := got.ID
							row := model.StatUser{
								UserID: got.UserID, SubscriptionID: &subID, ServerRate: 1,
								U: deltaU, D: deltaD, RecordType: "d", RecordAt: recordAt,
								CreatedAt: recordAt, UpdatedAt: recordAt,
							}
							addCol := func(col string) clause.Expr {
								if database.IsPostgres(tx) {
									return gorm.Expr("v2_stat_user." + col + " + EXCLUDED." + col)
								}
								return gorm.Expr(col + " + VALUES(" + col + ")")
							}
							return tx.Clauses(clause.OnConflict{
								Columns: []clause.Column{{Name: "server_rate"}, {Name: "subscription_id"}, {Name: "record_at"}},
								DoUpdates: clause.Set{
									{Column: clause.Column{Name: "u"}, Value: addCol("u")},
									{Column: clause.Column{Name: "d"}, Value: addCol("d")},
								},
							}).Create(&row).Error
						})
						if err != nil {
							errCh <- err
						}
					}
				}()
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("LockedTransaction(attempts=1) 并发更新不应冲突失败: %v", err)
			}

			var stat model.StatUser
			if err := db.Where("subscription_id = ? AND record_at = ?", sub.ID, recordAt).Take(&stat).Error; err != nil {
				t.Fatal(err)
			}
			wantU := int64(workers*rounds) * deltaU
			wantD := int64(workers*rounds) * deltaD
			if stat.U != wantU || stat.D != wantD {
				t.Errorf("累计流量 = (%d, %d)，期望 (%d, %d)", stat.U, stat.D, wantU, wantD)
			}
		})
	}
}
