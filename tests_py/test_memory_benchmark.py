import io, json, os, sys, unittest
from unittest.mock import patch
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
import memory_benchmark as mb


class T(unittest.TestCase):
    def test_tokens(self):
        self.assertEqual(mb.estimate_tokens(""), 0)
        self.assertEqual(mb.estimate_tokens("abcde"), 2)

    def test_recall(self):
        self.assertEqual(mb.recall_at_k(["Qdrant ok", "x"], ["qdrant", "vault"], 5), 0.5)
        self.assertEqual(mb.recall_at_k(["x", "qdrant"], ["qdrant"], 1), 0.0)
        self.assertEqual(mb.recall_at_k([], [], 3), 1.0)

    def test_extract(self):
        self.assertEqual(mb.extract_texts({"results": ["a", {"b": 1}]}), ["a", '{"b": 1}'])
        self.assertEqual(mb.extract_texts({"results": None}), [])

    def test_summary(self):
        s = mb.summarize([{"latency_ms": 10, "recall": 1, "tokens": 4},
                          {"latency_ms": 30, "recall": 0, "tokens": 8}])
        self.assertEqual((s["recall"], s["p50_ms"], s["p95_ms"], s["tokens_avg"]), (0.5, 20.0, 30.0, 6.0))
        self.assertEqual(mb.summarize([])["queries"], 0)

    def test_run_sends_limit_and_acl_headers(self):
        captured = []
        captured_headers = []

        def fake_urlopen(req, timeout=30):
            captured.append(json.loads(req.data.decode()))
            captured_headers.append({k.lower(): v for k, v in req.header_items()})
            return io.BytesIO(json.dumps({"results": ["qdrant"]}).encode())

        with patch("urllib.request.urlopen", side_effect=fake_urlopen):
            rows = mb.run("http://localhost:8080", [{"query": "test", "expected": ["qdrant"]}], 20)

        self.assertEqual(captured, [{"query": "test", "limit": 20}])
        self.assertEqual(captured_headers[0]["x-s9-tenant-id"], "section9")
        self.assertEqual(captured_headers[0]["x-s9-acl-roles"], "standard,public")
        self.assertIn("x-s9-mission-id", captured_headers[0])
        self.assertEqual(rows[0]["recall"], 1.0)

    def test_verify_acl_isolation(self):
        def fake_urlopen(req, timeout=30):
            return io.BytesIO(json.dumps({"results": [{"content": "public guide"}]}).encode())

        with patch("urllib.request.urlopen", side_effect=fake_urlopen):
            res = mb.verify_acl_isolation("http://localhost:8080", "secret", "TOP-SECRET")
        self.assertTrue(res["isolated"])


if __name__ == "__main__":
    unittest.main()
