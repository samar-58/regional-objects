import unittest

from catalog import latest


class CatalogTest(unittest.TestCase):
    def test_numeric_order(self):
        self.assertEqual(latest(["1.9", "1.10"]), "1.10")

    def test_prerelease(self):
        self.assertEqual(latest(["1.10", "2.0rc1"]), "1.10")

    def test_normalize(self):
        self.assertEqual(latest(["v01.02"]), "1.2")


if __name__ == "__main__":
    result = unittest.TestResult()
    unittest.defaultTestLoader.loadTestsFromTestCase(CatalogTest).run(result)
    for case, trace in result.errors:
        print(trace)
    print(result.testsRun, "tests", [case.id().split(".")[-1] for case, _ in result.failures])
    raise SystemExit(0 if result.wasSuccessful() else 1)
