import os
import runpy
import unittest
from unittest.mock import Mock, patch


def page(*ids, cursor=None):
    response = Mock(status_code=200)
    tweets = [{"id": i, "createdAt": "Sat Dec 19 00:00:00 +0000 2026"} for i in ids]
    response.json.return_value = {
        "tweets": tweets, "has_next_page": bool(cursor), "next_cursor": cursor,
    }
    return response


class TickerSearchTests(unittest.TestCase):
    def setUp(self):
        self.get = self.enterContext(patch("requests.get", return_value=page()))
        self.client = self.enterContext(patch("google.cloud.bigquery.Client")).return_value
        self.client.insert_rows_json.return_value = []
        self.enterContext(patch("dotenv.load_dotenv"))
        exists = os.path.exists
        self.enterContext(patch("os.path.exists", lambda path: path == "credentials.json" or exists(path)))
        self.enterContext(patch.dict(os.environ, {
            "TWITTER_API_KEY": "old", "BLIPBIRD_API_KEY": "new", "X_SEARCH_PROVIDER": "blipbird",
        }))

    def test_split_queries_cover_every_term_without_mixing_keys(self):
        config = runpy.run_path("fetchX.py", run_name="__main__")
        queries = []
        for request in self.get.call_args_list:
            self.assertEqual(request.args[0], "https://api.blipbird.com/twitter/tweet/advanced_search")
            self.assertEqual(request.kwargs["headers"], {"X-API-Key": "new"})
            self.assertFalse(request.kwargs["allow_redirects"])
            params = request.kwargs["params"]
            self.assertEqual(params["queryType"], "Top")
            self.assertLessEqual(len(params["query"]), 500)
            prefix, terms = params["query"].split(" ", 1)
            self.assertEqual(prefix, "since:" + config["QUERY_DATE"])
            queries.extend(terms.split(" OR "))
        self.assertEqual(queries, sum(config["QUERIES"].values(), []))

    def test_key_alone_keeps_original_search(self):
        del os.environ["X_SEARCH_PROVIDER"]
        runpy.run_path("fetchX.py", run_name="__main__")
        self.assertEqual(self.get.call_count, 5)
        first = self.get.call_args
        self.assertEqual(first.args[0], "https://api.twitterapi.io/twitter/tweet/advanced_search")
        self.assertEqual(first.kwargs["headers"], {"X-API-Key": "old"})

    def test_no_fallback_for_missing_key_or_invalid_provider(self):
        del os.environ["BLIPBIRD_API_KEY"]
        with self.assertRaisesRegex(ValueError, "BLIPBIRD_API_KEY"):
            runpy.run_path("fetchX.py", run_name="__main__")
        os.environ["X_SEARCH_PROVIDER"] = "typo"
        with self.assertRaisesRegex(ValueError, "X_SEARCH_PROVIDER"):
            runpy.run_path("fetchX.py", run_name="__main__")
        self.get.assert_not_called()

    def test_shared_limit_even_with_continuing_cursors(self):
        self.get.side_effect = lambda *args, **kw: page("1", cursor=str(self.get.call_count))
        runpy.run_path("fetchX.py", run_name="__main__")
        self.assertEqual(self.get.call_count, 5 * 15)
        rows = [r for c in self.client.insert_rows_json.call_args_list for r in c.args[1]]
        self.assertEqual([r["ticker"] for r in rows], ["AAPL", "MSFT", "TSLA", "GOOGL", "AMZN"])

    def test_cursor_is_local_to_each_chunk_and_cannot_loop(self):
        self.get.return_value = page("1", cursor="same")
        runpy.run_path("fetchX.py", run_name="__main__")
        first = [c.kwargs["params"]["cursor"] for c in self.get.call_args_list[:4]]
        self.assertEqual(first, ["", "", "same", "same"])
        self.assertEqual(self.get.call_count, 18)

    def test_later_failure_stops_without_resending_or_losing_written_rows(self):
        self.get.side_effect = [page("101", cursor="next"), Mock(status_code=429)]
        with self.assertRaisesRegex(RuntimeError, "HTTP 429"):
            runpy.run_path("fetchX.py", run_name="__main__")
        self.assertEqual(self.get.call_count, 2)
        self.client.insert_rows_json.assert_called_once()
        self.assertEqual(self.client.insert_rows_json.call_args.args[1][0]["id"], "101")
