package model_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/SimonSchneider/goslu/date"
	"github.com/SimonSchneider/pefigo"
	"github.com/SimonSchneider/pefigo/internal/model"
	"github.com/ncruces/go-sqlite3/vfs/memdb"
)

// startupShareAccountUpserts are the two Service calls that save a Startup Share Account's Tax Rate and
// Valuation Discount. Each saves inp for a new account and returns that account's ID.
var startupShareAccountUpserts = []struct {
	name   string
	upsert func(ctx context.Context, svc *model.Service, t *testing.T, inp model.StartupShareAccountInput) (string, error)
}{
	{"UpsertStartupShareAccount", func(ctx context.Context, svc *model.Service, t *testing.T, inp model.StartupShareAccountInput) (string, error) {
		inp.AccountID = mustAccount(t, svc, "Startup").ID
		_, err := svc.UpsertStartupShareAccount(ctx, inp)
		return inp.AccountID, err
	}},
	{"UpsertAccountWithStartupShares", func(ctx context.Context, svc *model.Service, t *testing.T, inp model.StartupShareAccountInput) (string, error) {
		acc, err := svc.UpsertAccountWithStartupShares(ctx, model.AccountInput{Name: "Startup"}, &inp)
		return acc.ID, err
	}},
}

func TestAStartupShareAccountWithoutATaxRateOrValuationDiscountGetsTheDefaults(t *testing.T) {
	for _, u := range startupShareAccountUpserts {
		t.Run(u.name, func(t *testing.T) {
			svc := newTestService(t)
			id, err := u.upsert(t.Context(), svc, t, model.StartupShareAccountInput{})
			if err != nil {
				t.Fatalf("save startup share account: %v", err)
			}
			ssa, err := svc.GetStartupShareAccount(t.Context(), id)
			if err != nil {
				t.Fatalf("get startup share account: %v", err)
			}
			if ssa.TaxRate != 0.15 {
				t.Errorf("expected the Tax Rate to default to 15%%, got %v", ssa.TaxRate)
			}
			if ssa.ValuationDiscountFactor != 0.50 {
				t.Errorf("expected the Valuation Discount to default to 50%%, got %v", ssa.ValuationDiscountFactor)
			}
		})
	}
}

func TestAStartupShareAccountKeepsAGivenTaxRateAndValuationDiscount(t *testing.T) {
	for _, u := range startupShareAccountUpserts {
		for _, given := range []float64{0, 0.4, 1} {
			t.Run(fmt.Sprintf("%s: %v", u.name, given), func(t *testing.T) {
				svc := newTestService(t)
				id, err := u.upsert(t.Context(), svc, t, model.StartupShareAccountInput{TaxRate: ptr(given), ValuationDiscountFactor: ptr(given)})
				if err != nil {
					t.Fatalf("save startup share account: %v", err)
				}
				ssa, err := svc.GetStartupShareAccount(t.Context(), id)
				if err != nil {
					t.Fatalf("get startup share account: %v", err)
				}
				if ssa.TaxRate != given || ssa.ValuationDiscountFactor != given {
					t.Errorf("expected a Tax Rate and Valuation Discount of %v, got %v and %v", given, ssa.TaxRate, ssa.ValuationDiscountFactor)
				}
			})
		}
	}
}

func TestATaxRateOrValuationDiscountOutside0To100PercentIsInvalid(t *testing.T) {
	invalid := map[string]model.StartupShareAccountInput{
		"Tax Rate below 0%":             {TaxRate: ptr(-0.01)},
		"Tax Rate above 100%":           {TaxRate: ptr(1.01)},
		"Valuation Discount below 0%":   {ValuationDiscountFactor: ptr(-0.01)},
		"Valuation Discount above 100%": {ValuationDiscountFactor: ptr(1.01)},
	}
	for _, u := range startupShareAccountUpserts {
		for name, inp := range invalid {
			t.Run(u.name+": "+name, func(t *testing.T) {
				svc := newTestService(t)
				id, err := u.upsert(t.Context(), svc, t, inp)
				if !errors.Is(err, model.ErrInvalidInput) {
					t.Fatalf("expected ErrInvalidInput, got %v", err)
				}
				if id == "" {
					return
				}
				if _, err := svc.GetStartupShareAccount(t.Context(), id); err == nil {
					t.Error("expected no startup share account to be saved")
				}
			})
		}
	}
}

func TestAnAccountWithAnInvalidTaxRateIsNotSaved(t *testing.T) {
	svc := newTestService(t)
	if _, err := svc.UpsertAccountWithStartupShares(t.Context(), model.AccountInput{Name: "Startup"}, &model.StartupShareAccountInput{TaxRate: ptr(1.5)}); !errors.Is(err, model.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput, got %v", err)
	}
	accs, err := svc.ListAccounts(t.Context())
	if err != nil {
		t.Fatalf("list accounts: %v", err)
	}
	if len(accs) != 0 {
		t.Errorf("expected no account to be saved, got %v", accs)
	}
}

// mustStartupWithChecking are a Startup Share account without share changes and a Checking account.
func mustStartupWithChecking(t *testing.T, svc *model.Service) (startup, checking model.Account) {
	t.Helper()
	startup, checking = mustAccount(t, svc, "Startup"), mustAccount(t, svc, "Checking")
	mustStartupShareAccount(t, svc, startup.ID, nil, nil)
	return startup, checking
}

func TestAShareChangeKeepsItsCashAccountUntilItIsSavedWithoutOne(t *testing.T) {
	svc := newTestService(t)
	ctx := t.Context()
	startup, checking := mustStartupWithChecking(t, svc)
	sale := model.ShareChangeInput{AccountID: startup.ID, Date: mustParseDate("2027-02-01"), DeltaShares: -40, TotalPrice: 20000, CashAccountID: checking.ID}

	saved, err := svc.UpsertShareChange(ctx, sale)
	if err != nil {
		t.Fatalf("save share change: %v", err)
	}
	if saved.CashAccountID != checking.ID {
		t.Errorf("expected the saved share change to have Checking as its Cash Account, got %q", saved.CashAccountID)
	}
	if got, err := svc.GetShareChange(ctx, saved.ID); err != nil || got.CashAccountID != checking.ID {
		t.Errorf("expected the share change to keep Checking as its Cash Account, got %+v (%v)", got, err)
	}

	sale.ID, sale.CashAccountID = saved.ID, ""
	if _, err := svc.UpsertShareChange(ctx, sale); err != nil {
		t.Fatalf("save share change without a Cash Account: %v", err)
	}
	if changes, err := svc.ListShareChanges(ctx, startup.ID); err != nil || len(changes) != 1 || changes[0].CashAccountID != "" {
		t.Errorf("expected the one share change without a Cash Account, got %+v (%v)", changes, err)
	}
}

func TestDeletingAShareChangesCashAccountKeepsTheShareChangeWithoutOne(t *testing.T) {
	svc := newTestService(t)
	ctx := t.Context()
	startup, checking := mustStartupWithChecking(t, svc)
	if _, err := svc.UpsertShareChange(ctx, model.ShareChangeInput{AccountID: startup.ID, Date: mustParseDate("2027-02-01"), DeltaShares: 100, TotalPrice: 1000, CashAccountID: checking.ID}); err != nil {
		t.Fatalf("save share change: %v", err)
	}

	if err := svc.DeleteAccount(ctx, checking.ID); err != nil {
		t.Fatalf("delete Checking: %v", err)
	}

	changes, err := svc.ListShareChanges(ctx, startup.ID)
	if err != nil || len(changes) != 1 || changes[0].DeltaShares != 100 || changes[0].CashAccountID != "" {
		t.Fatalf("expected Startup to keep its 100 shares bought, without a Cash Account, got %+v (%v)", changes, err)
	}
}

func TestAShareChangeLeavingItsEventKeepsItsCashAccount(t *testing.T) {
	svc := newTestService(t)
	ctx := t.Context()
	startup, checking := mustStartupWithChecking(t, svc)
	exit := mustEvent(t, svc, model.EventInput{Name: "Exit", Date: mustParseDate("2028-03-01")})
	sale, err := svc.UpsertShareChange(ctx, model.ShareChangeInput{AccountID: startup.ID, EventID: exit.ID, DateOffset: days(10), DeltaShares: -40, TotalPrice: 20000, CashAccountID: checking.ID})
	if err != nil {
		t.Fatalf("save share change: %v", err)
	}
	if sale.EventID != exit.ID || sale.CashAccountID != checking.ID {
		t.Fatalf("expected the sale in the Exit with Checking as its Cash Account, got %+v", sale)
	}

	mustRemoveFromEvent(t, svc, model.EventEntry{Kind: model.EventEntryShareChange, ID: sale.ID})

	got, err := svc.GetShareChange(ctx, sale.ID)
	if err != nil {
		t.Fatalf("get share change: %v", err)
	}
	if got.EventID != "" || got.Date != mustParseDate("2028-03-11") || got.CashAccountID != checking.ID || got.TotalPrice != 20000 {
		t.Errorf("expected the sale in the Baseline on 2028-03-11, still paid into Checking, got %+v", got)
	}
}

func TestAShareChangeWithANegativeTotalPriceOrAStartupShareAccountAsCashAccountIsInvalid(t *testing.T) {
	svc := newTestService(t)
	ctx := t.Context()
	startup, checking := mustStartupWithChecking(t, svc)
	// A Startup Share account's balance is derived from its shares, so money paid into one would be lost.
	otherStartup := mustAccount(t, svc, "Other startup")
	mustStartupShareAccount(t, svc, otherStartup.ID, nil, nil)
	valid := model.ShareChangeInput{AccountID: startup.ID, Date: mustParseDate("2027-02-01"), DeltaShares: -40, TotalPrice: 20000, CashAccountID: checking.ID}
	invalid := map[string]func(*model.ShareChangeInput){
		"a negative total price":                        func(sc *model.ShareChangeInput) { sc.TotalPrice = -20000 },
		"its own account as its Cash Account":           func(sc *model.ShareChangeInput) { sc.CashAccountID = startup.ID },
		"another Startup Share account as Cash Account": func(sc *model.ShareChangeInput) { sc.CashAccountID = otherStartup.ID },
	}
	for name, change := range invalid {
		t.Run(name, func(t *testing.T) {
			inp := valid
			change(&inp)
			if _, err := svc.UpsertShareChange(ctx, inp); !errors.Is(err, model.ErrInvalidInput) {
				t.Fatalf("expected ErrInvalidInput, got %v", err)
			}
			if changes, err := svc.ListShareChanges(ctx, startup.ID); err != nil || len(changes) != 0 {
				t.Errorf("expected no share change to be saved, got %+v (%v)", changes, err)
			}
		})
	}
	if _, err := svc.UpsertShareChange(ctx, valid); err != nil {
		t.Fatalf("expected the share change to be saved without them, got %v", err)
	}
}

// Nothing checks that the shares sold are owned. Shares bought once none are owned cost what that
// purchase paid per share: no earlier cost is carried over, and the part of the purchase that only
// makes up for shares sold but never owned costs nothing.
func TestSharesBoughtOnceNoneAreOwnedCostWhatThatPurchasePaidPerShare(t *testing.T) {
	type change struct{ shares, totalPrice float64 }
	for name, tc := range map[string]struct {
		changes             []change
		owned, costPerShare float64
	}{
		"sold to zero, then 10 bought for 500: 10 owned at 50 each": {
			changes: []change{{100, 100}, {-100, 0}, {10, 500}}, owned: 10, costPerShare: 50,
		},
		"10 sold that were never owned, then 10 bought for 100: none owned, at no cost": {
			changes: []change{{-10, 0}, {10, 100}}, owned: 0, costPerShare: 0,
		},
		"10 sold that were never owned, then 30 bought for 300: 20 owned at 10 each": {
			changes: []change{{-10, 0}, {30, 300}}, owned: 20, costPerShare: 10,
		},
		"10 bought for 100, 30 sold, then 25 bought for 100: 5 owned at 4 each": {
			changes: []change{{10, 100}, {-30, 0}, {25, 100}}, owned: 5, costPerShare: 4,
		},
	} {
		t.Run(name, func(t *testing.T) {
			svc := newTestService(t)
			startup := mustAccount(t, svc, "Startup")
			changes := make([]model.ShareChangeInput, len(tc.changes))
			for i, c := range tc.changes {
				changes[i] = model.ShareChangeInput{Date: mustParseDate("2021-01-01").Add(date.Duration(i) * date.Day), DeltaShares: c.shares, TotalPrice: c.totalPrice}
			}
			mustStartupShareAccount(t, svc, startup.ID, []model.InvestmentRoundInput{{Date: mustParseDate("2021-01-01"), Valuation: 1e6, PreMoneyShares: 1000}}, changes)

			page, err := svc.GetAccountEditPageData(t.Context(), startup.ID, nil)
			if err != nil {
				t.Fatalf("account edit page: %v", err)
			}
			if got := page.DerivedStartupShareSummary; got.SharesOwned != tc.owned || got.AvgPurchasePricePerShare != tc.costPerShare {
				t.Errorf("expected %v shares owned that cost %v each, got %+v", tc.owned, tc.costPerShare, got)
			}
		})
	}
}

func TestAStartupShareAccountsPageOffersEveryAccountButStartupShareAccountsAsCashAccount(t *testing.T) {
	svc := newTestService(t)
	startup, checking := mustStartupWithChecking(t, svc)
	otherStartup := mustAccount(t, svc, "Other startup")
	mustStartupShareAccount(t, svc, otherStartup.ID, nil, nil)
	savings := mustAccount(t, svc, "Savings")

	page, err := svc.GetAccountEditPageData(t.Context(), startup.ID, nil)
	if err != nil {
		t.Fatalf("account edit page: %v", err)
	}
	var offered []string
	for _, acc := range page.CashAccounts {
		offered = append(offered, acc.Name)
	}
	if want := []string{checking.Name, savings.Name}; !slices.Equal(offered, want) {
		t.Errorf("expected %v offered as Cash Account, got %v", want, offered)
	}
}

// Before a share change could have a Cash Account, a sale's total price was never used and nothing
// checked it, so one may be stored as a negative amount.
func TestMigratingToCashAccountsStoresWhatASaleBroughtInAsAPositiveAmount(t *testing.T) {
	ctx := t.Context()
	conn := memdb.TestDB(t)
	old, err := model.Open(ctx, migrationsBefore(t, "0034"), "static/migrations", conn)
	if err != nil {
		t.Fatalf("open database before Cash Accounts: %v", err)
	}
	for _, stmt := range []string{
		`INSERT INTO account (id, name, created_at, updated_at) VALUES ('startup', 'Startup', 0, 0)`,
		`INSERT INTO startup_share_account (account_id, tax_rate, valuation_discount_factor) VALUES ('startup', 0.3, 0.5)`,
		`INSERT INTO event (id, name, date, planned, created_at, updated_at) VALUES ('exit', 'Exit', 20000, TRUE, 0, 0)`,
		`INSERT INTO share_change (id, account_id, date, delta_shares, total_price, created_at, updated_at) VALUES ('bought', 'startup', 18000, 100, 1000, 0, 0)`,
		`INSERT INTO share_change (id, account_id, date, delta_shares, total_price, created_at, updated_at) VALUES ('refunded', 'startup', 18001, 10, -50, 0, 0)`,
		`INSERT INTO share_change (id, account_id, date, delta_shares, total_price, created_at, updated_at) VALUES ('sold', 'startup', 18002, -20, 6000, 0, 0)`,
		`INSERT INTO share_change (id, account_id, date, delta_shares, total_price, event_id, created_at, updated_at) VALUES ('sold-negative', 'startup', 10, -40, -20000, 'exit', 0, 0)`,
	} {
		if _, err := old.DB().ExecContext(ctx, stmt); err != nil {
			t.Fatalf("seed the database before Cash Accounts: %v", err)
		}
	}
	old.DB().Close()

	svc, err := model.Open(ctx, pefigo.StaticEmbeddedFS, "static/migrations", conn)
	if err != nil {
		t.Fatalf("migrate to Cash Accounts: %v", err)
	}
	t.Cleanup(func() { svc.DB().Close() })

	changes, err := svc.ListShareChanges(ctx, "startup")
	if err != nil {
		t.Fatalf("list share changes: %v", err)
	}
	got := map[string]float64{}
	for _, c := range changes {
		got[c.ID] = c.TotalPrice
		if c.CashAccountID != "" {
			t.Errorf("expected %s without a Cash Account, got %q", c.ID, c.CashAccountID)
		}
	}
	// Only the sale stored with a negative total price changes. A purchase's total price is what its
	// shares cost, so a negative one is left as it is.
	if want := map[string]float64{"bought": 1000, "refunded": -50, "sold": 6000, "sold-negative": 20000}; !maps.Equal(got, want) {
		t.Errorf("expected the total prices %v, got %v", want, got)
	}
	// The sale can be saved again, as leaving its Event saves it.
	mustRemoveFromEvent(t, svc, model.EventEntry{Kind: model.EventEntryShareChange, ID: "sold-negative"})
	if sold, err := svc.GetShareChange(ctx, "sold-negative"); err != nil || sold.EventID != "" || sold.Date != date.Date(20010) || sold.TotalPrice != 20000 {
		t.Errorf("expected the sale in the Baseline 10 days after the Exit's date, got %+v (%v)", sold, err)
	}
}
