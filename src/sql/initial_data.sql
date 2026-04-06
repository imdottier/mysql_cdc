-- 4. Insert 3 Contracts
INSERT INTO arrangement (
    arrangement_id, customer_id, arrangement_type, open_date
) VALUES
('ARR-001', 'CUST-888', 'Account', '2026-03-19'),     -- Standard checking
('ARR-002', 'CUST-999', 'Deposit', '2026-03-19'),     -- Savings/Interest
('ARR-003', 'CUST-777', 'Credit card', '2026-03-19'); -- Debt/Credit

-- 5. Assuming 1-to-1 relationship, insert 3 Accounts linked to the above Arrangements, all in USD
INSERT INTO account (account_id, arrangement_id, currency) VALUES
('ACC-001', 'ARR-001', 'USD'),
('ACC-002', 'ARR-002', 'USD'),
('ACC-003', 'ARR-003', 'USD');

-- 6. Insert XML data for each account in eb_contract_balance
INSERT INTO eb_contract_balance (account_id, xml_payload) VALUES
(
    'ACC-001',
    '<row id="ACC-001">
    <c1>2026-03-19</c1>
    <c2>2500.00</c2>
    <c3>2495.00</c3>
    <c4>
        <m>FT26078AAAAA</m>
    </c4>
    <c5>
        <m>08:30:15</m>
    </c5>
    <c6>
        <m>DEBIT</m>
    </c6>
    <c7>
        <m>STARBUCKS COFFEE</m>
    </c7>
    <c8>
        <m>-5.00</m>
    </c8>
</row>'
),
(
    'ACC-002',
    '<row id="ACC-002">
    <c1>2026-03-19</c1>
    <c2>15000.00</c2>
    <c3>15045.50</c3>
    <c4>
        <m>FT26078BBBBB</m>
    </c4>
    <c5>
        <m>23:59:59</m>
    </c5>
    <c6>
        <m>CREDIT</m>
    </c6>
    <c7>
        <m>MONTHLY INTEREST PAYOUT</m>
    </c7>
    <c8>
        <m>45.50</m>
    </c8>
</row>'
),
(
    'ACC-003',
    '<row id="ACC-003">
    <c1>2026-03-19</c1>
    <c2>0.00</c2>
    <c3>-120.00</c3>
    <c4>
        <m>FT26078CCCCC</m>
    </c4>
    <c5>
        <m>14:20:00</m>
    </c5>
    <c6>
        <m>DEBIT</m>
    </c6>
    <c7>
        <m>AMAZON.COM</m>
    </c7>
    <c8>
        <m>-120.00</m>
    </c8>
</row>'
);
