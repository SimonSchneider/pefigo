package finance_test

import (
	"math"
	"slices"
	"testing"

	"github.com/SimonSchneider/goslu/date"
	finance2 "github.com/SimonSchneider/pefigo/pkg/finance"
	"github.com/SimonSchneider/pefigo/pkg/uncertain"
)

// reportRecorderFunc is a ReportRecorder.
type reportRecorderFunc func(day date.Date, balances map[string]uncertain.Value) error

func (f reportRecorderFunc) OnReport(day date.Date, balances map[string]uncertain.Value) error {
	return f(day, balances)
}

type report struct {
	day      date.Date
	balances map[string]uncertain.Value
}

func parseDay(s string) date.Date {
	return Must(date.ParseDate(s))
}

func near(got, want float64) bool {
	return math.Abs(got-want) <= 1e-9*math.Max(1, math.Abs(want))
}

// runForecast runs a Forecast from start up to, but not on, end and returns its reports in order.
func runForecast(t *testing.T, start, end string, interval date.Cron, entities []finance2.Entity, transfers ...finance2.TransferTemplate) []report {
	t.Helper()
	var reports []report
	recorder := reportRecorderFunc(func(day date.Date, balances map[string]uncertain.Value) error {
		reports = append(reports, report{day: day, balances: balances})
		return nil
	})
	err := finance2.RunForecast(t.Context(), uncertain.NewConfig(1, 1), parseDay(start), parseDay(end), interval,
		entities, transfers, finance2.CompositeRecorder{ReportRecorder: recorder})
	if err != nil {
		t.Fatalf("run forecast: %v", err)
	}
	return reports
}

func reportDays(reports []report) []string {
	days := make([]string, 0, len(reports))
	for _, r := range reports {
		days = append(days, r.day.String())
	}
	return days
}

func TestRunForecastReportsEveryEntityOnEveryReportFromTheForecastStart(t *testing.T) {
	stale := newAccount("Stale", withBalance(parseDay("2023-06-01"), uncertain.NewFixed(1_000)))
	fresh := newAccount("Fresh", withBalance(parseDay("2026-10-24"), uncertain.NewFixed(100_000)))

	reports := runForecast(t, "2026-10-24", "2030-01-02", "*-01-01", mks(*stale, *fresh))

	if want := []string{"2027-01-01", "2028-01-01", "2029-01-01", "2030-01-01"}; !slices.Equal(reportDays(reports), want) {
		t.Fatalf("expected reports on %v, got %v", want, reportDays(reports))
	}
	for _, r := range reports {
		if len(r.balances) != 2 {
			t.Errorf("report on %s holds %d entities, expected 2", r.day, len(r.balances))
		}
		for _, id := range []string{stale.ID, fresh.ID} {
			if _, ok := r.balances[id]; !ok {
				t.Errorf("report on %s is missing %s", r.day, id)
			}
		}
	}
	if got := reports[0].balances[stale.ID].Mean(); got != 1_000 {
		t.Errorf("expected the stale entity to start at its Snapshot's 1000, got %f", got)
	}
	if got := reports[0].balances[fresh.ID].Mean(); got != 100_000 {
		t.Errorf("expected the fresh entity to start at its Snapshot's 100000, got %f", got)
	}
}

func TestRunForecastChargesTheForecastStartsTransfersBeforeItsFirstReport(t *testing.T) {
	acc := newAccount("Checking", withBalance(parseDay("2026-10-24"), uncertain.NewFixed(1_000)))
	deposit := newTransfer("", acc.ID, 1, "*-*-24", withFixed(uncertain.NewFixed(500)))

	reports := runForecast(t, "2026-10-24", "2026-12-01", "*-*-24", mks(*acc), deposit)

	if want := []string{"2026-10-24", "2026-11-24"}; !slices.Equal(reportDays(reports), want) {
		t.Fatalf("expected reports on %v, got %v", want, reportDays(reports))
	}
	for i, want := range []float64{1_500, 2_000} {
		if got := reports[i].balances[acc.ID].Mean(); got != want {
			t.Errorf("expected %f on %s, got %f", want, reports[i].day, got)
		}
	}
}

func TestRunForecastStartsAnEntityWithoutASnapshotAtZero(t *testing.T) {
	checking := newAccount("Checking", withBalance(parseDay("2026-10-24"), uncertain.NewFixed(1_000)))
	savings := newAccount("Savings")
	deposit := newTransfer("", savings.ID, 1, "*-11-15", withFixed(uncertain.NewFixed(500)))

	reports := runForecast(t, "2026-10-24", "2026-12-02", "*-*-01", mks(*checking, *savings), deposit)

	if want := []string{"2026-11-01", "2026-12-01"}; !slices.Equal(reportDays(reports), want) {
		t.Fatalf("expected reports on %v, got %v", want, reportDays(reports))
	}
	for i, want := range []float64{0, 500} {
		got, ok := reports[i].balances[savings.ID]
		if !ok {
			t.Errorf("report on %s is missing the entity without a Snapshot", reports[i].day)
		} else if got.Mean() != want {
			t.Errorf("expected %f on %s, got %f", want, reports[i].day, got.Mean())
		}
	}
}

func TestRunForecastPaysInterestIntoAnEntityWithoutASnapshot(t *testing.T) {
	payout := newAccount("Payout")
	savings := newAccount("Savings",
		withBalance(parseDay("2026-01-01"), uncertain.NewFixed(10_000)),
		withInterest(uncertain.NewFixed(0.10), "*-12-31", payout.ID),
	)

	// The Forecast starts on the payout day, so only that day's interest is paid out.
	reports := runForecast(t, "2026-12-31", "2027-01-02", "*-01-01", mks(*savings, *payout))

	if want := []string{"2027-01-01"}; !slices.Equal(reportDays(reports), want) {
		t.Fatalf("expected reports on %v, got %v", want, reportDays(reports))
	}
	want := 10_000 * (math.Pow(1.10, 1.0/365) - 1)
	if got := reports[0].balances[payout.ID].Mean(); !near(got, want) {
		t.Errorf("expected the interest %f in the entity without a Snapshot, got %f", want, got)
	}
	if got := reports[0].balances[savings.ID].Mean(); got != 10_000 {
		t.Errorf("expected the savings to keep 10000, got %f", got)
	}
}

func TestRunForecastIgnoresSnapshotsAfterTheForecastStart(t *testing.T) {
	recorded := newAccount("Recorded",
		withBalance(parseDay("2026-01-01"), uncertain.NewFixed(1_000)),
		withBalance(parseDay("2026-12-01"), uncertain.NewFixed(5_000)),
	)
	future := newAccount("Future", withBalance(parseDay("2026-12-01"), uncertain.NewFixed(7_000)))

	reports := runForecast(t, "2026-06-01", "2027-01-02", "*-01-01", mks(*recorded, *future))

	if want := []string{"2027-01-01"}; !slices.Equal(reportDays(reports), want) {
		t.Fatalf("expected reports on %v, got %v", want, reportDays(reports))
	}
	if got := reports[0].balances[recorded.ID].Mean(); got != 1_000 {
		t.Errorf("expected the Snapshot on or before the Forecast Start, 1000, got %f", got)
	}
	if got := reports[0].balances[future.ID].Mean(); got != 0 {
		t.Errorf("expected 0 for an entity with only a later Snapshot, got %f", got)
	}
}

func TestRunForecastReportsNothingWhenTheEndIsNotAfterTheStart(t *testing.T) {
	acc := newAccount("Checking", withBalance(parseDay("2026-10-24"), uncertain.NewFixed(1_000)))

	for _, end := range []string{"2026-10-24", "2026-10-01"} {
		if reports := runForecast(t, "2026-10-24", end, "*-*-*", mks(*acc)); len(reports) != 0 {
			t.Errorf("end %s: expected no reports, got %v", end, reportDays(reports))
		}
	}
}

func TestStartupGrowthWithoutAnInvestmentRoundIsZero(t *testing.T) {
	growth := &finance2.StartupGrowth{
		TotalShares:           uncertain.NewFixed(0),
		OwnedShares:           uncertain.NewFixed(100),
		Valuation:             uncertain.NewFixed(0),
		TaxRate:               uncertain.NewFixed(0.3),
		DiscountFactor:        uncertain.NewFixed(1),
		PurchasePricePerShare: uncertain.NewFixed(0),
	}

	if got := growth.Balance(uncertain.NewConfig(1, 1)); !got.IsFixed() || got.Mean() != 0 {
		t.Errorf("expected a fixed 0, got %s", got)
	}
}

func TestRunForecastValuesAStartupShareAccountFromItsFirstInvestmentRoundWithSharesAndAPricePerShare(t *testing.T) {
	startup := newAccount("Startup", func(e *finance2.Entity) {
		e.GrowthModel = &finance2.StartupGrowth{
			TotalShares:           uncertain.NewFixed(0),
			OwnedShares:           uncertain.NewFixed(100),
			Valuation:             uncertain.NewFixed(0),
			TaxRate:               uncertain.NewFixed(0),
			DiscountFactor:        uncertain.NewFixed(1),
			PurchasePricePerShare: uncertain.NewFixed(0),
			InvestmentRounds: map[date.Date]finance2.StartupGrowthInvestmentRound{
				// Without pre-money shares.
				parseDay("2027-02-01"): {PreMoneyValuation: uncertain.NewFixed(1_000_000), PreMoneyShares: uncertain.NewFixed(0), Investment: uncertain.NewFixed(100_000)},
				// 1,100 shares after the round, at 1,000 each.
				parseDay("2027-03-01"): {PreMoneyValuation: uncertain.NewFixed(1_000_000), PreMoneyShares: uncertain.NewFixed(1_000), Investment: uncertain.NewFixed(100_000)},
				// Without a price per share.
				parseDay("2027-04-01"): {PreMoneyValuation: uncertain.NewFixed(0), PreMoneyShares: uncertain.NewFixed(1_000), Investment: uncertain.NewFixed(0)},
			},
		}
	})

	reports := runForecast(t, "2027-01-01", "2027-05-02", "*-*-01", mks(*startup))

	want := map[string]float64{
		"2027-01-01": 0,
		"2027-02-01": 0,
		"2027-03-01": 100_000,
		"2027-04-01": 100_000,
		"2027-05-01": 100_000,
	}
	if len(reports) != len(want) {
		t.Fatalf("expected %d reports, got %v", len(want), reportDays(reports))
	}
	for _, r := range reports {
		if got := r.balances[startup.ID].Mean(); !near(got, want[r.day.String()]) {
			t.Errorf("expected %f on %s, got %f", want[r.day.String()], r.day, got)
		}
	}
}

func TestRunForecastAppliesEveryShareChangeOnADay(t *testing.T) {
	startup := newAccount("Startup", func(e *finance2.Entity) {
		e.GrowthModel = &finance2.StartupGrowth{
			TotalShares:           uncertain.NewFixed(1_000),
			OwnedShares:           uncertain.NewFixed(0),
			Valuation:             uncertain.NewFixed(1_000_000),
			TaxRate:               uncertain.NewFixed(0.5),
			DiscountFactor:        uncertain.NewFixed(1),
			PurchasePricePerShare: uncertain.NewFixed(0),
			ShareChanges: map[date.Date][]finance2.StartupGrowthShareChange{
				parseDay("2027-02-01"): {
					{DeltaShares: uncertain.NewFixed(10), TotalPrice: uncertain.NewFixed(100)},
					{DeltaShares: uncertain.NewFixed(20), TotalPrice: uncertain.NewFixed(400)},
				},
			},
		}
	})

	reports := runForecast(t, "2027-01-01", "2027-02-02", "*-02-01", mks(*startup))

	// 30 of 1,000 shares at 1M are worth 30,000, and half the gain over the 500 paid for them is tax.
	if want := 30_000 - (30_000-500)*0.5; len(reports) != 1 || !near(reports[0].balances[startup.ID].Mean(), want) {
		t.Fatalf("expected %f on 2027-02-01, got %v", want, reports)
	}
}

func TestRunForecastExercisesEveryOptionEndingOnADay(t *testing.T) {
	checking := newAccount("Checking", withBalance(parseDay("2027-01-01"), uncertain.NewFixed(100_000)))
	startup := newAccount("Startup", func(e *finance2.Entity) {
		e.GrowthModel = &finance2.StartupGrowth{
			TotalShares:           uncertain.NewFixed(1_000),
			OwnedShares:           uncertain.NewFixed(0),
			Valuation:             uncertain.NewFixed(1_000_000),
			TaxRate:               uncertain.NewFixed(0),
			DiscountFactor:        uncertain.NewFixed(1),
			PurchasePricePerShare: uncertain.NewFixed(0),
			Options: map[date.Date][]finance2.StartupGrowthOption{
				parseDay("2027-02-01"): {
					{StrikePricePerShare: uncertain.NewFixed(10), NumShares: uncertain.NewFixed(10), SourceAccountID: checking.ID},
					{StrikePricePerShare: uncertain.NewFixed(10), NumShares: uncertain.NewFixed(20), SourceAccountID: checking.ID},
				},
			},
		}
	})

	reports := runForecast(t, "2027-01-01", "2027-02-02", "*-02-01", mks(*checking, *startup))

	if len(reports) != 1 {
		t.Fatalf("expected one report, got %v", reportDays(reports))
	}
	// Both options are exercised: 30 more shares for 300.
	if want := 30.0 / 1_030 * 1_000_300; !near(reports[0].balances[startup.ID].Mean(), want) {
		t.Errorf("expected the startup to be worth %f, got %f", want, reports[0].balances[startup.ID].Mean())
	}
	if got := reports[0].balances[checking.ID].Mean(); got != 99_700 {
		t.Errorf("expected the strike price 300 to be paid from checking, got a balance of %f", got)
	}
}

// startupHolding is a startup of 1,000 shares at 1,000 each, of which 100 are owned, bought at 10 each,
// with a 30% tax on gains and a 50% valuation discount: it is worth 35,300 from 2027-01-01. Its share
// changes are on 2027-02-01.
func startupHolding(changes ...finance2.StartupGrowthShareChange) *finance2.Entity {
	return newAccount("Startup", func(e *finance2.Entity) {
		growth := &finance2.StartupGrowth{
			TotalShares:           uncertain.NewFixed(1_000),
			OwnedShares:           uncertain.NewFixed(100),
			Valuation:             uncertain.NewFixed(1_000_000),
			TaxRate:               uncertain.NewFixed(0.3),
			DiscountFactor:        uncertain.NewFixed(0.5),
			PurchasePricePerShare: uncertain.NewFixed(10),
			ShareChanges:          map[date.Date][]finance2.StartupGrowthShareChange{parseDay("2027-02-01"): changes},
		}
		e.GrowthModel = growth
		withBalance(parseDay("2027-01-01"), growth.Balance(uncertain.NewConfig(1, 1)))(e)
	})
}

func TestRunForecastPaysForASharePurchaseFromItsCashAccount(t *testing.T) {
	checking := newAccount("Checking", withBalance(parseDay("2027-01-01"), uncertain.NewFixed(1_000)))
	startup := startupHolding(finance2.StartupGrowthShareChange{
		DeltaShares: uncertain.NewFixed(20), TotalPrice: uncertain.NewFixed(400), CashAccountID: checking.ID,
	})

	reports := runForecast(t, "2027-01-01", "2027-02-02", "*-02-01", mks(*checking, *startup))

	if len(reports) != 1 {
		t.Fatalf("expected one report, got %v", reportDays(reports))
	}
	if got := reports[0].balances[checking.ID].Mean(); got != 600 {
		t.Errorf("expected the 400 paid from checking's 1,000, got a balance of %f", got)
	}
	// 120 shares are worth 60,000 after the discount, and cost 1,000 + 400: 30% of the gain is tax.
	if want := 60_000 - (60_000-1_400)*0.3; !near(reports[0].balances[startup.ID].Mean(), want) {
		t.Errorf("expected the startup to be worth %f, got %f", want, reports[0].balances[startup.ID].Mean())
	}
}

func TestRunForecastPaysASharesSaleAtTheDaysPricePerShareIntoItsCashAccountLessTheTaxOnTheGain(t *testing.T) {
	checking := newAccount("Checking", withBalance(parseDay("2027-01-01"), uncertain.NewFixed(1_000)))
	// The total price entered for a sale plays no part: the shares are sold at 1,000 each.
	startup := startupHolding(finance2.StartupGrowthShareChange{
		DeltaShares: uncertain.NewFixed(-40), TotalPrice: uncertain.NewFixed(20_000), CashAccountID: checking.ID,
	})

	reports := runForecast(t, "2027-01-01", "2027-02-02", "*-*-01", mks(*checking, *startup))

	if len(reports) != 2 {
		t.Fatalf("expected two reports, got %v", reportDays(reports))
	}
	before, after := reports[0].balances, reports[1].balances
	// 40 shares at 1,000 bring in 40,000. They cost 400, so the gain is 39,600 and its tax 11,880: 28,120
	// is paid in.
	if got := after[checking.ID].Mean(); !near(got, 29_120) {
		t.Errorf("expected checking's 1,000 and the 28,120 left after tax, got a balance of %f", got)
	}
	// The 60 shares left are worth 30,000 after the discount, and still cost 10 each.
	if want := 30_000 - (30_000-600)*0.3; !near(after[startup.ID].Mean(), want) {
		t.Errorf("expected the startup to be worth %f, got %f", want, after[startup.ID].Mean())
	}
	// The discount values the shares still held, not the ones sold: the 40 sold were worth 14,120 of the
	// startup's 35,300 and bring in 28,120, so the two accounts go from 36,300 to 50,300.
	if got := before[checking.ID].Mean() + before[startup.ID].Mean(); !near(got, 36_300) {
		t.Errorf("expected 36,300 in both accounts before the sale, got %f", got)
	}
	if got := after[checking.ID].Mean() + after[startup.ID].Mean(); !near(got, 50_300) {
		t.Errorf("expected 50,300 in both accounts after the sale, got %f", got)
	}
}

func TestRunForecastPaysASharesSaleAtALossIntoItsCashAccountInFull(t *testing.T) {
	checking := newAccount("Checking", withBalance(parseDay("2027-01-01"), uncertain.NewFixed(1_000)))
	startup := startupHolding(finance2.StartupGrowthShareChange{
		DeltaShares: uncertain.NewFixed(-40), TotalPrice: uncertain.NewFixed(20_000), CashAccountID: checking.ID,
	})
	// A round on the day of the sale values the 1,000 shares at 5 each: it applies before the sale.
	startup.GrowthModel.(*finance2.StartupGrowth).InvestmentRounds = map[date.Date]finance2.StartupGrowthInvestmentRound{
		parseDay("2027-02-01"): {PreMoneyValuation: uncertain.NewFixed(5_000), PreMoneyShares: uncertain.NewFixed(1_000), Investment: uncertain.NewFixed(0)},
	}

	reports := runForecast(t, "2027-01-01", "2027-02-02", "*-02-01", mks(*checking, *startup))

	// 40 shares at 5 bring in 200. They cost 400: the loss of 200 is neither taxed nor deducted.
	if len(reports) != 1 || reports[0].balances[checking.ID].Mean() != 1_200 {
		t.Fatalf("expected checking's 1,000 and the whole 200, got %v", reports)
	}
}

func TestRunForecastPaysNothingForSharesSoldWithoutAPricePerShare(t *testing.T) {
	checking := newAccount("Checking", withBalance(parseDay("2027-01-01"), uncertain.NewFixed(1_000)))
	startup := startupHolding(finance2.StartupGrowthShareChange{
		DeltaShares: uncertain.NewFixed(-40), TotalPrice: uncertain.NewFixed(20_000), CashAccountID: checking.ID,
	})
	// No investment round values the shares.
	growth := startup.GrowthModel.(*finance2.StartupGrowth)
	growth.TotalShares, growth.Valuation = uncertain.NewFixed(0), uncertain.NewFixed(0)

	reports := runForecast(t, "2027-01-01", "2027-02-02", "*-02-01", mks(*checking, *startup))

	if len(reports) != 1 || reports[0].balances[checking.ID].Mean() != 1_000 || reports[0].balances[startup.ID].Mean() != 0 {
		t.Fatalf("expected checking to keep its 1,000 and the startup to be worth nothing, got %v", reports)
	}
}

func TestRunForecastCountsNoCostForSharesSoldThatWereNeverOwned(t *testing.T) {
	checking := newAccount("Checking", withBalance(parseDay("2027-01-01"), uncertain.NewFixed(1_000)))
	// Nothing checks that the shares sold are owned: 130 are sold of the 100 owned.
	startup := startupHolding(finance2.StartupGrowthShareChange{DeltaShares: uncertain.NewFixed(-130), CashAccountID: checking.ID})

	reports := runForecast(t, "2027-01-01", "2027-02-02", "*-02-01", mks(*checking, *startup))

	// 130 shares at 1,000 bring in 130,000. Only the 100 owned cost anything, 1,000: the gain is 129,000
	// and its tax 38,700, so 91,300 is paid in.
	if len(reports) != 1 || !near(reports[0].balances[checking.ID].Mean(), 92_300) {
		t.Fatalf("expected checking's 1,000 and the 91,300 left after tax, got %v", reports)
	}
}

func TestRunForecastMovesNoMoneyForAShareChangeWithoutACashAccount(t *testing.T) {
	checking := newAccount("Checking", withBalance(parseDay("2027-01-01"), uncertain.NewFixed(1_000)))
	startup := startupHolding(
		finance2.StartupGrowthShareChange{DeltaShares: uncertain.NewFixed(20), TotalPrice: uncertain.NewFixed(400)},
		finance2.StartupGrowthShareChange{DeltaShares: uncertain.NewFixed(-60), TotalPrice: uncertain.NewFixed(30_000)},
	)

	reports := runForecast(t, "2027-01-01", "2027-02-02", "*-02-01", mks(*checking, *startup))

	if len(reports) != 1 || reports[0].balances[checking.ID].Mean() != 1_000 {
		t.Fatalf("expected checking to keep its 1,000, got %v", reports)
	}
	// 120 shares cost 1,400, and the 60 left after the sale half of it: they are worth 30,000 after the
	// discount.
	if want := 30_000 - (30_000-700)*0.3; !near(reports[0].balances[startup.ID].Mean(), want) {
		t.Errorf("expected the startup to be worth %f, got %f", want, reports[0].balances[startup.ID].Mean())
	}
}

func TestRunForecastCountsAnExercisedOptionsStrikePriceAsWhatItsSharesCost(t *testing.T) {
	checking := newAccount("Checking", withBalance(parseDay("2027-01-01"), uncertain.NewFixed(100_000)))
	startup := newAccount("Startup", func(e *finance2.Entity) {
		e.GrowthModel = &finance2.StartupGrowth{
			TotalShares:           uncertain.NewFixed(1_000),
			OwnedShares:           uncertain.NewFixed(0),
			Valuation:             uncertain.NewFixed(1_000_000),
			TaxRate:               uncertain.NewFixed(0.5),
			DiscountFactor:        uncertain.NewFixed(1),
			PurchasePricePerShare: uncertain.NewFixed(0),
			Options: map[date.Date][]finance2.StartupGrowthOption{
				parseDay("2027-02-01"): {{StrikePricePerShare: uncertain.NewFixed(100), NumShares: uncertain.NewFixed(10), SourceAccountID: checking.ID}},
			},
		}
	})

	reports := runForecast(t, "2027-01-01", "2027-02-02", "*-02-01", mks(*checking, *startup))

	if len(reports) != 1 {
		t.Fatalf("expected one report, got %v", reportDays(reports))
	}
	// 10 of 1,010 shares of 1,001,000, bought for the strike price of 1,000: half the gain over it is tax.
	gross := 10.0 / 1_010 * 1_001_000
	if want := gross - (gross-1_000)*0.5; !near(reports[0].balances[startup.ID].Mean(), want) {
		t.Errorf("expected the startup to be worth %f, got %f", want, reports[0].balances[startup.ID].Mean())
	}
}

// A share change or an exercised option moves its money once the day's growth is worked out on every
// account, so the other account earns nothing that day on what it is paid, and a full day on what it
// pays. Entities grow in no particular order, so every run is checked: before, the money moved in the
// middle of them, and the other account grew that day with or without it.
func TestRunForecastMovesTheMoneyOfShareChangesAndOptionsAfterTheDaysGrowth(t *testing.T) {
	day := parseDay("2027-02-01")
	dailyGrowth := math.Pow(1.10, 1.0/365)
	for name, tc := range map[string]struct {
		checking float64
		startup  func(checkingID string) *finance2.Entity
		want     float64 // checking on 2027-02-02
	}{
		// 40 shares at 1,000 less the 11,880 of tax are paid in on the 1st, and grow on the 2nd.
		"a sale": {
			checking: 0,
			startup: func(checkingID string) *finance2.Entity {
				return startupHolding(finance2.StartupGrowthShareChange{DeltaShares: uncertain.NewFixed(-40), CashAccountID: checkingID})
			},
			want: 28_120 * dailyGrowth,
		},
		// The 1,000 grow on the 1st, the 400 are paid, and the rest grows on the 2nd.
		"a purchase": {
			checking: 1_000,
			startup: func(checkingID string) *finance2.Entity {
				return startupHolding(finance2.StartupGrowthShareChange{DeltaShares: uncertain.NewFixed(20), TotalPrice: uncertain.NewFixed(400), CashAccountID: checkingID})
			},
			want: (1_000*dailyGrowth - 400) * dailyGrowth,
		},
		// The 100,000 grow on the 1st, the strike price of 300 is paid, and the rest grows on the 2nd.
		"an exercised option": {
			checking: 100_000,
			startup: func(checkingID string) *finance2.Entity {
				startup := startupHolding()
				startup.GrowthModel.(*finance2.StartupGrowth).Options = map[date.Date][]finance2.StartupGrowthOption{
					day: {{StrikePricePerShare: uncertain.NewFixed(10), NumShares: uncertain.NewFixed(30), SourceAccountID: checkingID}},
				}
				return startup
			},
			want: (100_000*dailyGrowth - 300) * dailyGrowth,
		},
	} {
		t.Run(name, func(t *testing.T) {
			for run := range 50 {
				checking := newAccount("Checking", withBalance(day, uncertain.NewFixed(tc.checking)), withFixedGrowth(uncertain.NewFixed(0.10)))
				startup := tc.startup(checking.ID)

				reports := runForecast(t, "2027-02-01", "2027-02-03", "*-02-02", mks(*checking, *startup))

				if len(reports) != 1 || !near(reports[0].balances[checking.ID].Mean(), tc.want) {
					t.Fatalf("run %d: expected checking to hold %f on 2027-02-02, got %v", run, tc.want, reports)
				}
			}
		})
	}
}

// Floating-point sums depend on their order: 1e16 less 1 then 2 is not 1e16 less 2 then 1. Two startups
// paying from one account on one day give one balance however the entities are ordered.
func TestRunForecastMovesSeveralStartupsMoneyOnADayInOneOrder(t *testing.T) {
	seen := map[float64]int{}
	for range 50 {
		checking := newAccount("Checking", withBalance(parseDay("2027-02-01"), uncertain.NewFixed(1e16)))
		entities := mks(*checking)
		for _, price := range []float64{1, 2} {
			entities = append(entities, *startupHolding(finance2.StartupGrowthShareChange{
				DeltaShares: uncertain.NewFixed(20), TotalPrice: uncertain.NewFixed(price), CashAccountID: checking.ID,
			}))
		}

		reports := runForecast(t, "2027-02-01", "2027-02-02", "*-02-01", entities)

		if len(reports) != 1 {
			t.Fatalf("expected one report, got %v", reportDays(reports))
		}
		seen[reports[0].balances[checking.ID].Mean()]++
	}
	if len(seen) != 1 {
		t.Errorf("expected one balance over 50 runs of the same Forecast, got %v", seen)
	}
}
