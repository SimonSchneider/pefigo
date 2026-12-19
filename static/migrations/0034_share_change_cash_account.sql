-- A share change may name a Cash Account: the account that pays for the shares it buys, or that is
-- paid for the shares it sells, less the tax on the gain. Without one it moves no money. A share
-- change records how many shares are owned, so deleting its Cash Account keeps it, without one.
--
-- A total price is the price paid or received, a positive amount. A sale's was never used and never
-- checked, so one stored as a negative amount becomes positive. A purchase's is what its shares cost,
-- so a negative one stays as it is.
-- migrate:up
ALTER TABLE share_change ADD COLUMN cash_account_id TEXT REFERENCES account (id) ON DELETE SET NULL;
CREATE INDEX idx_share_change_cash_account ON share_change (cash_account_id);
UPDATE share_change SET total_price = -total_price WHERE total_price < 0 AND delta_shares < 0;
