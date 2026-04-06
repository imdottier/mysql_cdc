-- Note that even if one of these records arrive later than when the balance record is processed,
-- that balance record would be saved for later retry

-- 9 + 10. Insert the arrangement and account records after the fact, simulating late data arrival
INSERT INTO bank_db.account (account_id, arrangement_id, currency) VALUES
('ACC-010', 'ARR-010', 'USD');
INSERT INTO bank_db.arrangement (
    arrangement_id, customer_id, arrangement_type, open_date
) VALUES
('ARR-010', 'CUST-888', 'Account', '2026-03-19');
