-- 7. Normal update to an existing record
UPDATE bank_db.eb_contract_balance
SET
    xml_payload
    = '<row id="ACC-003">
    <c1>2026-03-19</c1>
    <c2>0.00</c2>
    <c3>-117.00</c3>
    <c4>
        <m>FT26078CCCCC</m>
		<m>FT26078DDDDD</m>
    </c4>
    <c5>
        <m>14:20:00</m>
		<m>14:25:00</m>
    </c5>
    <c6>
        <m>DEBIT</m>
        <m>DEBIT</m>
    </c6>
    <c7>
        <m>AMAZON.COM</m>
        <m>BMAZON.COM</m>
    </c7>
    <c8>
        <m>-120.00</m>
        <m>-47.00</m>
    </c8>
</row>'
WHERE account_id = 'ACC-003'
