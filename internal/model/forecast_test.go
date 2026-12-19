package model_test

import (
	"math"
	"slices"
	"testing"

	"github.com/SimonSchneider/goslu/date"
	"github.com/SimonSchneider/pefigo/internal/model"
)

// mustStartupShareAccount makes accountID a Startup Share account without tax or discount, with the
// investment rounds and share changes.
func mustStartupShareAccount(t *testing.T, svc *model.Service, accountID string, rounds []model.InvestmentRoundInput, changes []model.ShareChangeInput) {
	t.Helper()
	ctx := t.Context()
	if _, err := svc.UpsertStartupShareAccount(ctx, model.StartupShareAccountInput{AccountID: accountID, TaxRate: ptr(0.0), ValuationDiscountFactor: ptr(1.0)}); err != nil {
		t.Fatalf("create startup share account: %v", err)
	}
	for _, ir := range rounds {
		ir.AccountID = accountID
		if _, err := svc.UpsertInvestmentRound(ctx, ir); err != nil {
			t.Fatalf("create investment round: %v", err)
		}
	}
	for _, sc := range changes {
		sc.AccountID = accountID
		if _, err := svc.UpsertShareChange(ctx, sc); err != nil {
			t.Fatalf("create share change: %v", err)
		}
	}
}

// point is a forecast point without lower and upper bounds.
func point(id string, day string, balance float64) model.PredictionBalanceSnapshot {
	return model.PredictionBalanceSnapshot{ID: id, Day: mustParseDate(day), Balance: balance}
}

func expectPoints(t *testing.T, got []model.PredictionBalanceSnapshot, want ...model.PredictionBalanceSnapshot) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("expected the points %+v, got %+v", want, got)
	}
}

func TestForecastStartsOnTheLatestSnapshotEvenMonthsBeforeToday(t *testing.T) {
	svc := newTestService(t)
	checking := mustAccount(t, svc, "Checking")
	savings := mustAccount(t, svc, "Savings")
	start := date.Today().Add(-182 * date.Day)
	mustSnapshot(t, svc, checking.ID, start.Add(-30*date.Day), 1000)
	mustSnapshot(t, svc, savings.ID, start, 5000)
	interval := date.Cron("*-*-01")

	rec := forecastWith(t, svc, model.PredictionParams{Duration: ptr(date.Year), Samples: ptr[int64](1), Quantile: ptr(0.0), SnapshotInterval: interval, GroupBy: model.GroupByTotal})

	first := start
	for !interval.Matches(first) {
		first = first.Add(date.Day)
	}
	if len(rec.snapshots) == 0 || rec.snapshots[0] != (model.PredictionBalanceSnapshot{ID: "total", Day: first, Balance: 6000}) {
		t.Fatalf("expected the first point on %s, the first Forecast Interval day from the Forecast Start %s, with both accounts, got %+v", first, start, rec.snapshots)
	}
}

func TestForecastStartsOnASnapshotDatedAfterToday(t *testing.T) {
	svc := newTestService(t)
	start := date.Today().Add(40 * date.Day)
	mustSnapshot(t, svc, mustAccount(t, svc, "Checking").ID, date.Today().Add(-10*date.Day), 1000)
	mustSnapshot(t, svc, mustAccount(t, svc, "Savings").ID, start, 5000)

	rec := forecastWith(t, svc, model.PredictionParams{Duration: ptr(3 * date.Day), Samples: ptr[int64](1), Quantile: ptr(0.0), SnapshotInterval: "*-*-*", GroupBy: model.GroupByTotal})

	want := make([]model.PredictionBalanceSnapshot, 3)
	for i := range want {
		want[i] = model.PredictionBalanceSnapshot{ID: "total", Day: start.Add(date.Duration(i) * date.Day), Balance: 6000}
	}
	expectPoints(t, rec.snapshots, want...)
}

// The Forecast is computed from its Forecast Inputs alone: its points are on days years before today,
// as they would be on any other day.
func TestForecastPointsDependOnlyOnTheForecastInputs(t *testing.T) {
	svc := newTestService(t)
	checking := mustAccount(t, svc, "Checking")
	mustSnapshot(t, svc, checking.ID, mustParseDate("2021-03-10"), 1000)
	mustTransferTemplate(t, svc, model.TransferTemplate{
		Name: "Salary", ToAccountID: checking.ID, AmountType: "fixed", AmountFixed: newFixedValue(100),
		Recurrence: "*-*-15", StartDate: mustParseDate("2021-01-01"), Enabled: true,
	})

	rec := forecastWith(t, svc, model.PredictionParams{Duration: ptr(80 * date.Day), Samples: ptr[int64](1), Quantile: ptr(0.0), SnapshotInterval: "*-*-28", GroupBy: model.GroupByNone})

	expectPoints(t, rec.snapshots,
		point(checking.ID, "2021-03-28", 1100),
		point(checking.ID, "2021-04-28", 1200),
		point(checking.ID, "2021-05-28", 1300),
	)
}

func TestNoForecastWithoutASnapshot(t *testing.T) {
	for name, seed := range map[string]func(t *testing.T, svc *model.Service){
		"without accounts": func(t *testing.T, svc *model.Service) {},
		"with a Startup Share account alone": func(t *testing.T, svc *model.Service) {
			equity := mustAccountType(t, svc, "Equity", "#ff00ff")
			startup := mustTypedAccount(t, svc, "Startup", equity.ID)
			mustStartupShareAccount(t, svc, startup.ID,
				[]model.InvestmentRoundInput{{Date: mustParseDate("2025-01-01"), Valuation: 1e6, PreMoneyShares: 1000}},
				[]model.ShareChangeInput{{Date: mustParseDate("2025-01-01"), DeltaShares: 10, TotalPrice: 100}},
			)
			// Its Snapshots are ignored, and an account without a Snapshot has none either.
			mustSnapshot(t, svc, startup.ID, mustParseDate("2025-02-01"), 5000)
			mustTypedAccount(t, svc, "Not recorded yet", equity.ID)
		},
	} {
		t.Run(name, func(t *testing.T) {
			svc, timers := newForecastTestService(t, nil)
			seed(t, svc)
			addFutureSpecialDate(t, svc)
			startForecast(svc)

			sub := subscribe(t, svc)
			timers.fire()

			expectEventTypes(t, received(sub.Events), model.ForecastEventStarted, model.ForecastEventDone)
			if rows := subscribe(t, svc).Rows; len(rows) != 0 {
				t.Fatalf("expected the Dashboard Forecast to be empty, got %v", rows)
			}
			rec := forecastWith(t, svc, model.PredictionParams{Duration: ptr(date.Year), Samples: ptr[int64](1), Quantile: ptr(0.0), SnapshotInterval: "*-*-*", GroupBy: model.GroupByType})
			if len(rec.setup.Marklines) == 0 || len(rec.snapshots) != 0 || !rec.closed {
				t.Fatalf("expected /chart to send its setup and close without forecast points, got %+v", rec)
			}
		})
	}
}

func TestDashboardForecastRunsFromTheForecastStartThroughTheLastSpecialDate(t *testing.T) {
	svc, timers := newForecastTestService(t, nil)
	ctx := t.Context()
	savings := mustAccountType(t, svc, "Savings", "#00ff00")
	stale := mustAccountType(t, svc, "Stale", "#0000ff")
	mustSnapshot(t, svc, mustTypedAccount(t, svc, "Savings", savings.ID).ID, mustParseDate("2021-01-10"), 1000)
	mustSnapshot(t, svc, mustTypedAccount(t, svc, "Stale", stale.ID).ID, mustParseDate("2020-06-01"), 500)
	mustForecastSettings(t, svc, model.ForecastSettingsInput{Interval: "*-*-15"})
	// Both Special Dates are before today, but after the Forecast Start.
	for _, d := range []string{"2021-03-01", "2021-06-15"} {
		if _, err := svc.UpsertSpecialDate(ctx, model.SpecialDateInput{Name: d, Date: mustParseDate(d)}); err != nil {
			t.Fatalf("create special date: %v", err)
		}
	}
	startForecast(svc)
	timers.fire()

	var want []model.ForecastCacheRow
	for _, d := range []string{"2021-01-15", "2021-02-15", "2021-03-15", "2021-04-15", "2021-05-15", "2021-06-15"} {
		want = append(want,
			model.ForecastCacheRow{AccountTypeID: savings.ID, BalancePoint: model.BalancePoint{Date: mustParseDate(d), Balance: 1000}},
			model.ForecastCacheRow{AccountTypeID: stale.ID, BalancePoint: model.BalancePoint{Date: mustParseDate(d), Balance: 500}},
		)
	}
	sub := subscribe(t, svc)
	if sub.Status.State != model.ForecastStateDone {
		t.Fatalf("expected the Forecast Run to be Done, got %+v", sub.Status)
	}
	expectSameRows(t, sub.Rows, want)
}

func TestDashboardForecastIsEmptyWhenTheLastSpecialDateIsOnOrBeforeTheForecastStart(t *testing.T) {
	for name, offset := range map[string]date.Duration{"before": -20 * date.Day, "on": 0} {
		t.Run(name, func(t *testing.T) {
			svc, timers := newForecastTestService(t, nil)
			ctx := t.Context()
			// The Forecast Start is after today, and so is the Special Date.
			start := date.Today().Add(100 * date.Day)
			mustSnapshot(t, svc, mustAccount(t, svc, "Checking").ID, start, 1000)
			mustForecastSettings(t, svc, model.ForecastSettingsInput{Interval: "*-*-*"})
			if _, err := svc.UpsertSpecialDate(ctx, model.SpecialDateInput{Name: "Retirement", Date: start.Add(offset)}); err != nil {
				t.Fatalf("create special date: %v", err)
			}
			startForecast(svc)

			sub := subscribe(t, svc)
			timers.fire()

			expectEventTypes(t, received(sub.Events), model.ForecastEventStarted, model.ForecastEventDone)
			if rows := subscribe(t, svc).Rows; len(rows) != 0 {
				t.Fatalf("expected the Dashboard Forecast to be empty, got %v", rows)
			}
		})
	}
}

func TestForecastShowsATransferIntoAnAccountWithoutASnapshot(t *testing.T) {
	svc := newTestService(t)
	checkingType := mustAccountType(t, svc, "Checking", "#ff0000")
	savingsType := mustAccountType(t, svc, "Savings", "#00ff00")
	checking := mustTypedAccount(t, svc, "Checking", checkingType.ID)
	savings := mustTypedAccount(t, svc, "New savings", savingsType.ID)
	mustSnapshot(t, svc, checking.ID, mustParseDate("2021-01-10"), 1000)
	mustTransferTemplate(t, svc, model.TransferTemplate{
		Name: "Save", FromAccountID: checking.ID, ToAccountID: savings.ID, AmountType: "fixed", AmountFixed: newFixedValue(500),
		Recurrence: "*-01-20", StartDate: mustParseDate("2021-01-01"), Enabled: true,
	})

	rec := forecastWith(t, svc, model.PredictionParams{Duration: ptr(30 * date.Day), Samples: ptr[int64](1), Quantile: ptr(0.0), SnapshotInterval: "*-*-28", GroupBy: model.GroupByType})

	expectPoints(t, rec.pointsOf(savingsType.ID), point(savingsType.ID, "2021-01-28", 500))
	expectPoints(t, rec.pointsOf(checkingType.ID), point(checkingType.ID, "2021-01-28", 500))
}

func TestForecastValuesAStartupShareAccountWithoutInvestmentRoundsAtZero(t *testing.T) {
	svc := newTestService(t)
	equity := mustAccountType(t, svc, "Equity", "#ff00ff")
	startup := mustTypedAccount(t, svc, "Startup", equity.ID)
	mustStartupShareAccount(t, svc, startup.ID, nil, []model.ShareChangeInput{{Date: mustParseDate("2021-01-01"), DeltaShares: 10, TotalPrice: 100}})
	mustSnapshot(t, svc, mustAccount(t, svc, "Checking").ID, mustParseDate("2021-01-10"), 1000)

	rec := forecastWith(t, svc, model.PredictionParams{Duration: ptr(60 * date.Day), Samples: ptr[int64](100), Quantile: ptr(0.8), SnapshotInterval: "*-*-28", GroupBy: model.GroupByType})

	expectPoints(t, rec.pointsOf(equity.ID), point(equity.ID, "2021-01-28", 0), point(equity.ID, "2021-02-28", 0))
}

func TestForecastStartsAStartupShareAccountAtItsDerivedValue(t *testing.T) {
	svc := newTestService(t)
	equity := mustAccountType(t, svc, "Equity", "#ff00ff")
	startup := mustTypedAccount(t, svc, "Startup", equity.ID)
	mustStartupShareAccount(t, svc, startup.ID,
		[]model.InvestmentRoundInput{
			{Date: mustParseDate("2021-01-01"), Valuation: 1e6, PreMoneyShares: 1000},
			{Date: mustParseDate("2021-04-01"), Valuation: 2e6, PreMoneyShares: 1000},
		},
		[]model.ShareChangeInput{
			{Date: mustParseDate("2021-02-10"), DeltaShares: 10, TotalPrice: 100},
			{Date: mustParseDate("2021-03-05"), DeltaShares: 10, TotalPrice: 100},
		},
	)
	mustSnapshot(t, svc, mustAccount(t, svc, "Checking").ID, mustParseDate("2021-02-10"), 1000)

	rec := forecastWith(t, svc, model.PredictionParams{Duration: ptr(70 * date.Day), Samples: ptr[int64](1), Quantile: ptr(0.0), SnapshotInterval: "*-*-10", GroupBy: model.GroupByType})

	// The share change on the Forecast Start counts once: 10 of 1000 shares at 1M, then 20 shares, then
	// 20 shares at 2M from the later investment round.
	expectPoints(t, rec.pointsOf(equity.ID),
		point(equity.ID, "2021-02-10", 10000),
		point(equity.ID, "2021-03-10", 20000),
		point(equity.ID, "2021-04-10", 40000),
	)
}

func TestForecastIgnoresSnapshotsOnAStartupShareAccount(t *testing.T) {
	svc := newTestService(t)
	equity := mustAccountType(t, svc, "Equity", "#ff00ff")
	startup := mustTypedAccount(t, svc, "Startup", equity.ID)
	mustStartupShareAccount(t, svc, startup.ID,
		[]model.InvestmentRoundInput{{Date: mustParseDate("2021-01-01"), Valuation: 1e6, PreMoneyShares: 1000}},
		[]model.ShareChangeInput{{Date: mustParseDate("2021-01-01"), DeltaShares: 10, TotalPrice: 100}},
	)
	mustSnapshot(t, svc, mustAccount(t, svc, "Checking").ID, mustParseDate("2021-02-10"), 1000)
	params := model.PredictionParams{Duration: ptr(30 * date.Day), Samples: ptr[int64](1), Quantile: ptr(0.0), SnapshotInterval: "*-*-28", GroupBy: model.GroupByType}
	before := forecastWith(t, svc, params).snapshots

	// One Snapshot would be its Starting Balance, the other would move the Forecast Start.
	mustSnapshot(t, svc, startup.ID, mustParseDate("2021-02-01"), 777)
	mustSnapshot(t, svc, startup.ID, mustParseDate("2021-03-01"), 999)
	after := forecastWith(t, svc, params).snapshots

	expectPoints(t, before, point(equity.ID, "2021-02-28", 10000), point("", "2021-02-28", 1000))
	expectPoints(t, after, before...)
}

func TestForecastExercisesEveryOptionEndingOnADay(t *testing.T) {
	svc := newTestService(t)
	ctx := t.Context()
	equity := mustAccountType(t, svc, "Equity", "#ff00ff")
	startup := mustTypedAccount(t, svc, "Startup", equity.ID)
	checking := mustAccount(t, svc, "Checking")
	mustStartupShareAccount(t, svc, startup.ID,
		[]model.InvestmentRoundInput{{Date: mustParseDate("2021-01-01"), Valuation: 1e6, PreMoneyShares: 1000}},
		[]model.ShareChangeInput{{Date: mustParseDate("2021-01-01"), DeltaShares: 10, TotalPrice: 100}},
	)
	for _, shares := range []float64{10, 20} {
		if _, err := svc.UpsertStartupShareOption(ctx, model.StartupShareOptionInput{
			AccountID: startup.ID, SourceAccountID: checking.ID, Shares: shares, StrikePricePerShare: 10,
			GrantDate: mustParseDate("2020-01-01"), EndDate: mustParseDate("2021-03-01"),
		}); err != nil {
			t.Fatalf("create startup share option: %v", err)
		}
	}
	mustSnapshot(t, svc, checking.ID, mustParseDate("2021-02-10"), 100_000)

	rec := forecastWith(t, svc, model.PredictionParams{Duration: ptr(30 * date.Day), Samples: ptr[int64](1), Quantile: ptr(0.0), SnapshotInterval: "*-*-10", GroupBy: model.GroupByNone})

	// Both options are exercised on their End Date: 30 more shares, paid 300 from checking.
	points := rec.pointsOf(startup.ID)
	if want := 1_000_300 * (40.0 / 1_030); len(points) != 2 || math.Abs(points[1].Balance-want) > 1e-6 {
		t.Fatalf("expected the startup to be worth %f on 2021-03-10, got %+v", want, points)
	}
	expectPoints(t, rec.pointsOf(checking.ID), point(checking.ID, "2021-02-10", 100_000), point(checking.ID, "2021-03-10", 99_700))
}

// mustTaxedStartup is a Startup Share account of 1 000 shares at 1 000 each from 2021-01-01, with the
// tax rate on gains and no valuation discount unless one is given, and the share changes.
func mustTaxedStartup(t *testing.T, svc *model.Service, taxRate, discountFactor float64, changes ...model.ShareChangeInput) model.Account {
	t.Helper()
	startup := mustAccount(t, svc, "Startup")
	mustStartupShareAccount(t, svc, startup.ID, []model.InvestmentRoundInput{{Date: mustParseDate("2021-01-01"), Valuation: 1e6, PreMoneyShares: 1000}}, changes)
	if _, err := svc.UpsertStartupShareAccount(t.Context(), model.StartupShareAccountInput{AccountID: startup.ID, TaxRate: &taxRate, ValuationDiscountFactor: &discountFactor}); err != nil {
		t.Fatalf("set tax rate and valuation discount: %v", err)
	}
	return startup
}

func TestForecastMovesWhatSharesCostAndBringInThroughTheirCashAccount(t *testing.T) {
	svc := newTestService(t)
	checking := mustAccount(t, svc, "Checking")
	startup := mustTaxedStartup(t, svc, 0.3, 0.5,
		model.ShareChangeInput{Date: mustParseDate("2021-01-01"), DeltaShares: 100, TotalPrice: 1000},
		model.ShareChangeInput{Date: mustParseDate("2021-03-01"), DeltaShares: -40, TotalPrice: 20000, CashAccountID: checking.ID},
		model.ShareChangeInput{Date: mustParseDate("2021-04-01"), DeltaShares: 20, TotalPrice: 400, CashAccountID: checking.ID},
	)
	mustSnapshot(t, svc, checking.ID, mustParseDate("2021-02-10"), 1000)

	rec := forecastWith(t, svc, model.PredictionParams{Duration: ptr(60 * date.Day), Samples: ptr[int64](1), Quantile: ptr(0.0), SnapshotInterval: "*-*-10", GroupBy: model.GroupByNone})

	// The 40 shares are sold at the round's 1 000 each, whatever total price was entered: 40 000. They
	// cost 10 each, so of the gain of 39 600, 30% is tax, and 28 120 is paid in. The 20 bought cost the
	// 400 entered.
	expectPoints(t, rec.pointsOf(checking.ID),
		point(checking.ID, "2021-02-10", 1000),
		point(checking.ID, "2021-03-10", 29120),
		point(checking.ID, "2021-04-10", 28720),
	)
	// 100 shares that cost 1 000, then 60 that cost 600, then 80 that cost 1 000, each worth 500 after
	// the discount and less 30% of the gain.
	for day, want := range map[string]float64{"2021-02-10": 35300, "2021-03-10": 21180, "2021-04-10": 28300} {
		if got := balanceOn(t, rec, startup.ID, day); !approxEqual(got, want, 1e-6) {
			t.Errorf("on %s: expected Startup worth %v, got %v", day, want, got)
		}
	}
}

func TestForecastMovesNoMoneyForAShareChangeOnOrBeforeTheForecastStart(t *testing.T) {
	svc := newTestService(t)
	checking := mustAccount(t, svc, "Checking")
	startup := mustTaxedStartup(t, svc, 0.3, 0.5,
		model.ShareChangeInput{Date: mustParseDate("2021-01-01"), DeltaShares: 100, TotalPrice: 1000, CashAccountID: checking.ID},
		model.ShareChangeInput{Date: mustParseDate("2021-02-10"), DeltaShares: -40, TotalPrice: 20000, CashAccountID: checking.ID},
	)
	mustSnapshot(t, svc, checking.ID, mustParseDate("2021-02-10"), 1000)

	rec := forecastWith(t, svc, model.PredictionParams{Duration: ptr(30 * date.Day), Samples: ptr[int64](1), Quantile: ptr(0.0), SnapshotInterval: "*-*-10", GroupBy: model.GroupByNone})

	// The purchase and the sale are taken to be in Checking's Snapshot of 1 000: the 60 shares left are
	// held from the Forecast Start.
	expectPoints(t, rec.pointsOf(checking.ID), point(checking.ID, "2021-02-10", 1000), point(checking.ID, "2021-03-10", 1000))
	for _, day := range []string{"2021-02-10", "2021-03-10"} {
		if got := balanceOn(t, rec, startup.ID, day); !approxEqual(got, 21180, 1e-6) {
			t.Errorf("on %s: expected Startup's 60 shares worth 21 180, got %v", day, got)
		}
	}
}

func TestSharesCostTheSameOnAverageWhicheverSideOfTheForecastStartTheyChangeOn(t *testing.T) {
	// 100 shares bought for 100 cost 1 each, and so do the 50 left after a sale. With 50 more bought for
	// 500, the 100 shares cost 550: 5.50 each.
	for name, forecastStart := range map[string]string{
		"before the sale":          "2021-01-15",
		"before the second buy":    "2021-02-15",
		"after every share change": "2021-03-15",
	} {
		t.Run(name, func(t *testing.T) {
			svc := newTestService(t)
			startup := mustTaxedStartup(t, svc, 0.5, 1,
				model.ShareChangeInput{Date: mustParseDate("2021-01-10"), DeltaShares: 100, TotalPrice: 100},
				model.ShareChangeInput{Date: mustParseDate("2021-02-10"), DeltaShares: -50},
				model.ShareChangeInput{Date: mustParseDate("2021-03-10"), DeltaShares: 50, TotalPrice: 500},
			)
			mustSnapshot(t, svc, mustAccount(t, svc, "Checking").ID, mustParseDate(forecastStart), 1000)

			rec := forecastThrough(t, svc, "2021-03-31", nil)

			// 100 of 1 000 shares at 1M are worth 100 000, and half the gain over the 550 they cost is tax.
			if got := balanceOn(t, rec, startup.ID, "2021-03-28"); !approxEqual(got, 50275, 1e-6) {
				t.Errorf("expected Startup worth 50 275 on 2021-03-28, got %v", got)
			}
			page, err := svc.GetAccountEditPageData(t.Context(), startup.ID, nil)
			if err != nil {
				t.Fatalf("account edit page: %v", err)
			}
			if got := page.DerivedStartupShareSummary; got.SharesOwned != 100 || got.AvgPurchasePricePerShare != 5.5 {
				t.Errorf("expected the page to show 100 shares that cost 5.50 each, got %+v", got)
			}
		})
	}
}
