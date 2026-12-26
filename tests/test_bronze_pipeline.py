import unittest

from walmart_project.bronze_pipeline import (
    REQUIRED_TABLES,
    quote_identifier,
    validate_required_tables,
)


class BronzePipelineTests(unittest.TestCase):
    def test_quote_identifier_escapes_embedded_quotes(self) -> None:
        self.assertEqual(quote_identifier('order"items'), '"order""items"')

    def test_required_table_validation_allows_discovered_additional_tables(
        self,
    ) -> None:
        validate_required_tables(set(REQUIRED_TABLES) | {"future_source"})

    def test_required_table_validation_reports_missing_sources(self) -> None:
        with self.assertRaisesRegex(ValueError, "customers"):
            validate_required_tables(set(REQUIRED_TABLES) - {"customers"})


if __name__ == "__main__":
    unittest.main()
