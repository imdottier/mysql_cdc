-- Insert of an non existing account and arrangement
-- This record should be pushed into the dead letter table for retrying later
-- In reality the lateness can be caused by Kafka,
-- but we simulate it manually by insert order here

-- 8. Insert a new record for a non-existing account and arrangement
INSERT INTO bank_db.eb_contract_balance (account_id, xml_payload) VALUES
('ACC-010', '<row id="ACC-010">
    <c1>2026-03-19</c1>
    <c2>2500.00</c2>
    <c3>2495.00</c3>
    <c4>
        <m>FT26078AAAAD</m>
    </c4>
    <c5>
        <m>20:00:15</m>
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
</row>');
