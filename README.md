[![Run WSB Reddit Scraper Daily](https://github.com/MaximilianAdF/ML-finance/actions/workflows/daily_fetchWSB.yml/badge.svg)](https://github.com/MaximilianAdF/ML-finance/actions/workflows/daily_fetchWSB.yml)
[![Run X API Bi Daily](https://github.com/MaximilianAdF/ML-finance/actions/workflows/biDaily_fetchX.yml/badge.svg)](https://github.com/MaximilianAdF/ML-finance/actions/workflows/biDaily_fetchX.yml)
# ML-finance

## Running the X ticker import

The default TwitterAPI.io search has been discontinued. For an optional paid search source,
set `X_SEARCH_PROVIDER=blipbird` and a separate `BLIPBIRD_API_KEY` in the environment
running `python fetchX.py`. Keep the existing BigQuery setup. The scheduled workflow supplies
only the original Twitter key, so it will not switch automatically.

The importer splits long keyword lists into separate Top searches. Each ticker shares a
15-request limit across those searches. Each page can incur a minimum charge even if empty,
and removing duplicate posts locally does not reduce the bill. Ranking across split searches
can differ from one combined search. The user timeline helper and Reddit job are unchanged.

Run `python -m unittest -q test_fetchX` with the project dependencies installed to exercise
the import with mocked HTTP and BigQuery clients. This does not require credentials.
