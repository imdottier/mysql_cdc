-- This file contains the DDL statements to create the necessary tables in MySQL for the CDC pipeline.
-- 1. Create the `arrangement` table to store customer arrangements.
CREATE TABLE arrangement (
    arrangement_id VARCHAR(30) PRIMARY KEY,
    customer_id VARCHAR(30) NOT NULL,
    arrangement_type VARCHAR(50) NOT NULL,
    open_date DATE NOT NULL,
    ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP ()
);

--- 2. Create the `account` table to store account details
CREATE TABLE account (
    account_id VARCHAR(30) PRIMARY KEY,
    arrangement_id VARCHAR(30) UNIQUE NOT NULL,
    currency VARCHAR(3) NOT NULL,
    ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP ()
);

-- 3. Create the `eb_contract_balance` table to store XML data for each account
CREATE TABLE eb_contract_balance (
    account_id VARCHAR(30) PRIMARY KEY,
    xml_payload TEXT NOT NULL
);

-- xml_payload should look like this:

-- <row id="ACC-001">
--     <c1>2026-03-19</c1> # statement date
--     <c2>2500.00</c2> # opening balance
--     <c3>2495.00</c3> # closing balance right now
--     <c4>
--         <m>FT26078AAAAA</m> # list of transaction_id
--     </c4>
--     <c5>
--         <m>08:30:15</m> # list of transaction times
--     </c5>
--     <c6>
--         <m>DEBIT</m> # ... transaction types
--     </c6>
--     <c7>
--         <m>STARBUCKS COFFEE</m> # ... transaction descriptions
--     </c7>
--     <c8>
--         <m>-5.00</m> # ... transaction amounts
--     </c8>
-- </row>
