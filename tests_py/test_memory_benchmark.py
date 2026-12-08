import os, sys, unittest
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
        self.assertEqual((s["recall"], s["p50_ms"], s["tokens_avg"]), (0.5, 20.0, 6.0))
        self.assertEqual(mb.summarize([])["queries"], 0)


if __name__ == "__main__":
    unittest.main()
