import unittest
from decimal import Decimal
from cdc_consumer import event_id, sql_bigint, sql_decimal, sql_event_time, sql_string

class SqlLiteralTests(unittest.TestCase):
    def test_string_escapes_single_quote(self):
        self.assertEqual(sql_string("O'Connor"), "'O''Connor'")
    def test_none_string_becomes_typed_null(self):
        self.assertEqual(sql_string(None), "CAST(NULL AS VARCHAR)")
    def test_bigint_cast(self):
        self.assertEqual(sql_bigint(1001), "CAST(1001 AS BIGINT)")
        self.assertEqual(sql_bigint(None), "CAST(NULL AS BIGINT)")
    def test_decimal_rounds_to_two_places(self):
        self.assertEqual(sql_decimal("123.456"), "CAST('123.46' AS DECIMAL(14, 2))")
        self.assertEqual(sql_decimal(Decimal("0")), "CAST('0.00' AS DECIMAL(14, 2))")
    def test_none_decimal_becomes_typed_null(self):
        self.assertEqual(sql_decimal(None), "CAST(NULL AS DECIMAL(14, 2))")
    def test_invalid_decimal_is_rejected(self):
        with self.assertRaises(ValueError):
            sql_decimal("not-a-number")
    def test_event_time_uses_milliseconds(self):
        self.assertEqual(sql_event_time(1700000000123), "from_unixtime(CAST(1700000000123 AS DOUBLE) / 1000.0)")

class EventIdentityTests(unittest.TestCase):
    def test_event_id_is_deterministic(self):
        a = event_id("bank-cdc.public.accounts", 1, 42)
        b = event_id("bank-cdc.public.accounts", 1, 42)
        self.assertEqual(a, b)
        self.assertEqual(len(a), 64)
    def test_event_id_changes_with_offset(self):
        a = event_id("bank-cdc.public.accounts", 1, 42)
        b = event_id("bank-cdc.public.accounts", 1, 43)
        self.assertNotEqual(a, b)

if __name__ == "__main__":
    unittest.main()
