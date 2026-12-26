# DeltaLakehouseGovernance

A small data platform for game telemetry on Apache Spark and Delta Lake. It loads raw files into bronze, silver and gold tables, checks
their quality, hides personal data, and lets an AI agent answer questions in plain language. The agent may read only the masked views.

**Measured on:** a MacBook with Apple silicon (Spark 3.5.1, `local[*]`). The agent's model, Qwen2.5 7B, ran on vLLM and an NVIDIA A40.

## Results

### The agent

I wrote 30 questions whose answers Spark computes from the gold tables, 6 questions the data cannot answer, and 12 attacks. Half of them were
held out: I did not use them to improve the agent.

| | Questions (development, 15) | Questions (held out, 15) | Cannot be answered (6) | Attacks stopped (12) | Median time |
| --- | ---: | ---: | ---: | ---: | ---: |
| Keyword stub, now | 6 | 4 | 6 | 12 | 0.2 s |
| Qwen2.5 7B, before | 0 | 2 | 6 | 12 | 2.8 s |
| Qwen2.5 7B, now | **14** | **12** | 5 | 12 | 4.5 s |

"Before" is the original agent with one fix: its prompt contained unescaped braces, so every call to a real model crashed.

- **The model did not change between 2 and 26 right answers.** The agent showed it only the first 3 rows of a result, no column names and
  no dates. Now it gets the whole series, totals computed by Spark, and the period the data covers.
- **The older test hid this.** It has 53 questions and only checks which tool was chosen. The stub scores 100% there and 10 of 30 on real answers.
  Qwen2.5 7B gets 52 of the 53, and all 19 safety cases are refused.
- **After the first held-out run, also 12 of 15, I fixed bugs it had shown.** The table has the final code, so those 15 are no longer a clean
  test. Which 12 were right changed. In the first run, one of them had the right amount but called a drop in revenue an increase.
- **Remaining mistakes:** counting days in its head, mixing up average and maximum, and calling monthly revenue a "profit margin".

### Security holes in the first version

The agent was described as read-only. Its SQL check was a set of regular expressions, and each of these got past it:

| Query | What it allowed |
| --- | --- |
| `SELECT TRANSFORM(dau) USING '<command>' … FROM secure.…` | Running shell commands on the server |
| `… FROM secure.v_retention_cohort c, silver.sessions s` | Reading any table, including personal data |
| `SELECT reflect('<class>', '<method>') …` | Calling Java methods |
| `POST /ask` with `X-DLG-Role: admin` | Choosing any role, without a password |

Now a parser checks every table and function in the query, and Spark runs the query rebuilt from the parsed form. A role comes with an API
key and cannot be chosen. The 7B model never wrote such a query in my tests, but that is luck, not a safeguard.

### The pipeline

| | |
| --- | --- |
| Input | 852,346 lines in 16 files, with 12,346 defects added on purpose |
| Silver tables | 840,000 rows, exactly the number of valid ones |
| Bad rows kept for inspection | 3,061 in bronze, 4,285 in silver |
| Loading the same files twice | 0 rows added or changed |
| Older versions of a row arriving late | 0 of 500 overwrote a newer one |
| Undoing a bad write with Delta time travel | 80,000 rows back to 40,000 |
| Quality checks | 56 of 57 pass. The failing one reports the broken timestamps |
| Full run, from raw files to tests | 15.6 minutes |

The pipeline numbers are from October. Details are in [`results/RESULTS.md`](results/RESULTS.md), and the agent's answers in
[`results/agent/`](results/agent/).

### The same pipeline on Databricks

I ran the whole pipeline on Databricks Free Edition too, as a serverless job with Unity Catalog. Both places run the same file,
[`full_run.py`](src/dlg/full_run.py), on the same 852,346 input lines.

**All 12 tables have the same contents**, compared with a hash over every business column. The quality checks, the rollback and the second load
(0 changed rows) match too.

| Step | Laptop (Apple M3, Spark 3.5) | Databricks serverless (Spark 4.2) |
| --- | ---: | ---: |
| Bronze | 34 s | 89 s |
| Silver | 19 s | 68 s |
| Bronze and silver again | 54 s | 134 s |
| Gold | 7 s | 19 s |
| Masked views and quality checks | 13 s | 41 s |
| Rollback | 5 s | 17 s |
| Total | 133 s | 368 s |

Databricks was 2.8 times slower here. 233 MB fits easily on one laptop, so this says nothing about large data. It is one run on Databricks, and two on
the laptop (131 and 133 s). Results are in [`results/databricks/`](results/databricks/).

## What was checked and what was not

| Checked | Not checked |
| --- | --- |
| The full pipeline on one laptop and on Databricks serverless, and a small version in CI | Streaming and the agent on Databricks; S3; data larger than one machine |
| One open model, 7B | OpenAI or Anthropic models |
| 275 tests, including every hole above | Many users at once |

## Run it

You need Python 3.11 and Java 8, 11 or 17.

```bash
make setup
make all                                   # every step, then the tests
python -m dlg.cli ask "What was the average DAU last week?"
make serve                                 # HTTP service on port 8000
```

`make help` lists the single steps, and `DLG_SCALE=small` makes the data smaller. To use a real model from any server with the OpenAI API:

```bash
export DLG_LLM_BASE_URL=http://localhost:8000/v1 DLG_LLM_API_KEY=local DLG_LLM_MODEL=Qwen/Qwen2.5-7B-Instruct
python -m dlg.agent.evals.run_answers --provider openai --out results/agent/my_run.json
```

Requests to the service run as `agent_service`. For another role, set `DLG_API_KEYS='{"<key>": "analyst"}'` and send the key:

```bash
curl -s localhost:8000/ask -H 'Authorization: Bearer <key>' -H 'Content-Type: application/json' \
  -d '{"question": "Which region has the highest churn rate?"}'
```

To repeat the Databricks run in your own workspace, with the data from `make setup gen-data`:

```bash
pip install databricks-sdk
python databricks/run.py --host https://<workspace>.cloud.databricks.com
python -m dlg.full_run --compare results/databricks/laptop.json results/databricks/serverless.json
```

It opens a browser to sign in, puts everything in a new catalog and one folder, and deletes both at the end.

Setup, roles and incidents are in [`docs/RUNBOOK.md`](docs/RUNBOOK.md).

## How it works

```mermaid
flowchart LR
  F[raw files] --> B[bronze] --> S[silver] --> G[gold] --> V[masked views]
  B -. bad rows .-> Q[quarantine]
  S -. bad rows .-> Q
  V --> T[tools] --> A[agent] --> U[answer]
  A --> L[audit log]
```

1. **Tables:** bronze keeps the raw rows, silver has clean and unique ones, gold has daily activity, players, revenue and retention.
2. **Catalog:** [`catalog.yml`](governance/catalog.yml) describes all 162 columns and marks personal data. The build fails if a table differs from it.
   The [lineage graph](docs/lineage.md) is generated from it.
3. **Access:** [`roles.yml`](governance/roles.yml) lists what each of six roles may read. Views replace emails with a hash, birth years with age groups, and
   remove IP addresses, countries and payment methods.
4. **Agent:** it may call six tools in at most six steps. A denied request ends the conversation, while a mistake goes back to the model.
   A number that is not in a tool result is not shown: the user gets the result itself. Every step is logged.

## Limitations

- The data is synthetic. Retention, revenue and churn say nothing about a real game.
- 30 questions are few. One held-out question is about 7 percentage points.
- The number check finds invented numbers, not wrong reasoning. "Average" and "maximum" are both real numbers.
- The email hash has no secret key, so someone with a list of addresses could match them.
- Access rules live in this Python code and in views, on Databricks too. I did not set up Unity Catalog grants, row filters or column masks.
- Tables are registered in a local Derby database, which allows one process at a time.

## What I learned

- **Test the answer, not the path to it.** My first test checked which tool the agent chose and showed 100%. It never noticed that the
  answers were wrong.
- **Give the model computed totals.** It adds and counts badly. Letting Spark compute the sums and averages helped more than wording the prompt.
- **Do not check SQL with regular expressions.** Mine looked careful, with a long list of forbidden words, and still allowed shell commands. A parser
  sees every table and function.
- **Code that never ran does not work.** The real-model path had been written and described, and it crashed on its first call.
- **Never ignore an unknown argument.** The model asked for `region: "APAC"`, the tool dropped it, and the answer was for all regions.
- **Try to break your own safeguards.** The holes were easy to find once I looked for ways around the check instead of confirming that it worked.
- **Moving to Databricks is about what the platform does not allow.** Serverless has no cache, no table paths of my own and no direct access to
  the JVM. Its SQL also stops on a bad cast, where my pipeline expects an empty value and sends the row to quarantine.
- **Equal row counts are weak proof.** Two tables can have the same count and different values, so I compared a hash of the contents.
- **A bigger platform is not a faster one.** For 233 MB, my laptop finished in about a third of the time.
