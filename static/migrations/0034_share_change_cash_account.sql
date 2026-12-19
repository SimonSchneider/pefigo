-- A share change may name a Cash Account: the account that pays for the shares it buys, or that
-- receives what the shares it sells brought in, less the tax on the gain. Without one it moves no
-- money. A share change records how many shares are owned, so deleting its Cash Account keeps it,
-- without one.
-- migrate:up
ALTER TABLE share_change ADD COLUMN cash_account_id TEXT REFERENCES account (id) ON DELETE SET NULL;
CREATE INDEX idx_share_change_cash_account ON share_change (cash_account_id);
