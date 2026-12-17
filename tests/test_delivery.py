import importlib.util
from pathlib import Path
import unittest
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("demo_producer", ROOT / "scripts/kafka_produce_sales.py")
producer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(producer)


class DeliveryTests(unittest.TestCase):
    def test_timeout_is_not_success(self):
        client = Mock()
        client.flush.return_value = 1
        with self.assertRaises(RuntimeError):
            producer.send_batch(1, client)

    def test_delivery_error_is_not_success(self):
        client = Mock()
        client.produce.side_effect = lambda *a, **kw: kw["on_delivery"]("error", None)
        client.flush.return_value = 0
        with self.assertRaises(RuntimeError):
            producer.send_batch(1, client)

    def test_offset_gap_and_duplicate_cancel_in_total_only(self):
        cursor = Mock()
        cursor.fetchall.return_value = [(5, 1), (7, 2)]
        with self.assertRaisesRegex(RuntimeError, "missing=1, duplicates=1"):
            producer.verify_positions(cursor, [[1, 5], [1, 6], [1, 7]], 3)

    def test_two_partitions_and_unrelated_offsets(self):
        cursor = Mock()
        cursor.fetchall.side_effect = [[(17, 1), (19, 1)], [(17, 1)]]
        producer.verify_positions(cursor, [[0, 17], [1, 17], [0, 19]], 3)
        self.assertEqual(cursor.execute.call_count, 2)
        self.assertIn("IN (17,19)", cursor.execute.call_args_list[0].args[0])

    def test_invalid_offsets_never_reach_sql(self):
        for ack in ([], [[0, -1]], [[0, "1)"]], [[0, 0], [0, 0]]):
            cursor = Mock()
            with self.assertRaises(ValueError):
                producer.verify_positions(cursor, ack, len(ack))
            cursor.execute.assert_not_called()


if __name__ == "__main__":
    unittest.main()
