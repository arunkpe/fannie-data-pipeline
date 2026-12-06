# Fannie Mae data pipeline

Reusable acquisition and panel-processing code for authorized Fannie Mae Single-Family Loan Performance records. Maintained separately from the AI 388 mortgage-modeling study.

## Scope

- `src/fannie_download.py`: authenticated quarter requests, fresh signed download URLs, streaming writes, ZIP CRC checks and atomic publication.
- `src/fannie_sequences.py`: streaming conversion of repeated monthly performance records into one loan-level Parquet row with monthly arrays and QA counts.
- `tests/`: offline synthetic tests; no credentials, API calls or licensed records required.

This repository does **not** fit prediction models or choose a fixed outcome horizon. The month-30 eligibility rules and model experiments live in `ai388-coursework/final-project`.

The sequence schema is loan ID, first/last reporting month, observation and gap counts, and arrays of reporting months, reported ages and delinquency statuses. Field name `states` means delinquency status, not geographic state.

## Install and test

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
```

## Download authorized quarters

Get the required provider access and credentials independently. Set `FANNIE_CLIENT_ID` and `FANNIE_CLIENT_SECRET` in your shell or secret manager, never in committed code. The token endpoint can be changed with `FANNIE_TOKEN_URL` if the provider changes its authentication setup.

```bash
python src/fannie_download.py \
  --years 2015 2016 2017 2018 2019 \
  --quarters Q1 Q2 Q3 Q4 \
  --raw-dir /absolute/private/path/fannie/raw
```

The CLI requires explicit years and destination; importing it does not authenticate, create folders or download files. Existing valid ZIPs are reused. Expired signed URLs are refreshed on retry. Failed downloads produce a nonzero exit code. Unpublished/empty quarters are reported without creating an archive. Requested years do not establish actual source coverage; check the provider's available releases.

## Convert a quarter to sequences

```bash
FANNIE_RAW_DIR=/absolute/private/path/fannie/raw \
FANNIE_SEQUENCE_DIR=/absolute/private/path/fannie/sequences \
python src/fannie_sequences.py 2017Q1
```

The parser expects one pipe-delimited CSV per ZIP and **114 fields**, as inspected for the original study. It validates the width, reporting dates, duplicate loan-months and ascending loan grouping. It sorts reporting months inside each loan and counts internal gaps. It does not fill gaps with current status. It refuses to overwrite existing Parquet outputs and removes incomplete output files after failure.

**Across the wider archive, audit schema versions before a bulk conversion.** Older/newer provider formats must get an explicit mapping rather than silently reusing column offsets. Multiple downloaded files for one quarter receive suffixes; merging such files is not implemented by the sequence reader.

## Connection to the research repository

The coursework's final fixed-month-30 builder can read authorized raw quarter ZIPs directly. It does not require a round trip through this sequence format. Earlier exploratory 2017Q1 work used these sequences plus separate metadata/label tables. Keeping extraction and experiments separate permits new horizons and economic-period studies without changing acquisition code.

## Data and source rights

No raw data, loan IDs, Parquet files, credentials or signed URLs are committed. Obtain the data under the provider's applicable terms: https://capitalmarkets.fanniemae.com/credit-risk-transfer/single-family-credit-risk-transfer/fannie-mae-single-family-loan-performance-data

Code was recovered from the existing Cetus ingestion scripts on December 5, 2026. Release changes add explicit configuration, import safety and secret-safe error logging; the underlying endpoint/download flow and panel mapping come from those scripts. No new live download is claimed in the offline tests. No open-source license is selected automatically.
