import unittest

from restless_client import PatchError, apply_patch


class TestPatch(unittest.TestCase):
    def test_set_nested_and_purity(self):
        doc = {"tasks": [{"id": "t1", "done": False}], "count": 1}
        out = apply_patch(doc, [
            {"op": "set", "path": ["tasks", 0, "done"], "value": True},
            {"op": "set", "path": ["count"], "value": 2}])
        self.assertEqual(out, {"tasks": [{"id": "t1", "done": True}], "count": 2})
        self.assertEqual(doc["count"], 1)  # input not mutated

    def test_root_set_type_change(self):
        self.assertEqual(apply_patch({"a": 1}, [
            {"op": "set", "path": [], "value": [1, 2]}]), [1, 2])

    def test_set_null_and_new_key_and_append(self):
        out = apply_patch({"xs": [1]}, [
            {"op": "set", "path": ["xs", 1], "value": None},
            {"op": "set", "path": ["new"], "value": True}])
        self.assertEqual(out, {"xs": [1, None], "new": True})

    def test_numeric_segment_into_object_coerces(self):
        self.assertEqual(apply_patch({"3": "a"}, [
            {"op": "set", "path": [3], "value": "b"}]), {"3": "b"})

    def test_delete_key_and_array_element(self):
        out = apply_patch({"a": 1, "xs": [1, 2, 3]}, [
            {"op": "delete", "path": ["a"]},
            {"op": "delete", "path": ["xs", 0]}])
        self.assertEqual(out, {"xs": [2, 3]})

    def test_splice_insert_remove_clamp(self):
        self.assertEqual(apply_patch({"xs": [1, 4]}, [
            {"op": "splice", "path": ["xs"], "index": 1,
             "deleteCount": 0, "items": [2, 3]}]), {"xs": [1, 2, 3, 4]})
        self.assertEqual(apply_patch([1, 2, 3], [
            {"op": "splice", "path": [], "index": 1,
             "deleteCount": 99, "items": []}]), [1])  # clamps past end

    def test_empty_patch(self):
        self.assertEqual(apply_patch({"a": [1]}, []), {"a": [1]})

    def test_invalid_ops_raise(self):
        cases = [
            ({"a": 1}, [{"op": "delete", "path": []}]),               # root delete
            ({"xs": []}, [{"op": "set", "path": ["xs", 2], "value": 1}]),  # > len
            ({"xs": []}, [{"op": "set", "path": ["xs", "0"], "value": 1}]),
            ({}, [{"op": "set", "path": ["a", "b"], "value": 1}]),    # no intermediates
            ({"a": 1}, [{"op": "delete", "path": ["b"]}]),
            ({"xs": [1]}, [{"op": "splice", "path": ["xs"], "index": 5,
                            "deleteCount": 0, "items": []}]),
            ({"xs": [1]}, [{"op": "splice", "path": ["xs"], "index": 0,
                            "deleteCount": -1, "items": []}]),
            ({"a": 1}, [{"op": "splice", "path": ["a"], "index": 0,
                         "deleteCount": 0, "items": []}]),
            ({"a": 1}, [{"op": "nope", "path": []}]),
            ({"a": 1}, [{"op": "set", "path": ["a"]}]),               # value required
            ({"a": 1}, [{"op": "set", "path": [True], "value": 1}]),  # bool index
        ]
        for doc, patch in cases:
            with self.subTest(patch=patch):
                with self.assertRaises(PatchError):
                    apply_patch(doc, patch)


if __name__ == "__main__":
    unittest.main()
