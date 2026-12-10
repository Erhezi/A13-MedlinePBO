# Medline PBO Setup and Run Guide

This document is for the person who will run this script on a Windows machine or private server.

The pipeline uses an encrypted application secret. The encrypted values stay in `.env`, and the shared passphrase is stored separately as a Windows environment variable.

The root folder in the examples below is:

```text
your_path_to_this_folder\A13-MedlinePBO
```

## Project Layout — Five Pipelines

This repo runs **five** pipelines that share common infrastructure:

- **Medline PBO** — run `python main.py --report medline_pbo`, config `reports/medline_pbo/config.yaml`, launcher `run_medline_pbo.bat` (scheduled Tue/Thu).
- **Medline Allocation** — run `python main.py --report medline_allocation`, config `reports/medline_allocation/config.yaml`, launcher `run_medline_allocation.bat` (scheduled Mon–Fri).
- **Medline Fill-Kill** — run `python main.py --report medline_fillkill`, config `reports/medline_fillkill/config.yaml`, launcher `run_medline_fillkill.bat` (Task Scheduler "Medline Fill-Kill Hourly", `--prd`: every day hourly at :30, 6:30 AM–11:30 PM). A data load only, with no Excel output; see below.
- **Medline Daily Autosub** — run `python main.py --report medline_autosub`, config `reports/medline_autosub/config.yaml`, launcher `run_medline_autosub.bat` (Task Scheduler "Medline Daily Autosub", `--prd`: every day, weekends included, at 7:50 AM and 8:50 AM; loads each new export once). A data load only, with no Excel output; see below.
- **Medline Order Timing** — run `python main.py --report medline_ordertiming`, config `reports/medline_ordertiming/config.yaml`, launcher `run_medline_ordertiming.bat` (Task Scheduler "Medline Order Timing Hourly", `--prd`: every day hourly at :28, 6:28 AM–11:28 PM, 2 min before Fill-Kill). A data load only, with no Excel output; see below.

All of them run through the single entry point `main.py`, selected with `--report`. Add `--config <path>` only to override a report's default config.

One operational note for **Medline Fill-Kill**: each run downloads the newest `MHS - FILL KILL REPORT-<stamp>.xlsx` attachment (subject "Insight Report : MHS - FILL KILL REPORT", footer "LUM Fill-Kill Report v3"; since v1.2, first mailed 2026-11-16), truncates and reloads `SCSFileIngestor.MedlineFillKill.medlinefillkill_stg` with it, then upserts (MERGE) staging into `SCSFileIngestor.MedlineFillKill.MedlineFillKill`, keyed on (`Sales Order #`, `Order Line #`). Each file is a day-to-date snapshot, so a later file the same day refreshes the earlier lines. Source column names are kept as-is, except that v3's `Customer Service Comments (SAP order line level Internal Item History Text - Z106)` loads into the existing `Internal Order Comments from SAP (Z106)` column. The 291 rows of the 2026-09 `WPH - FILL KILL REPORT` test export are no longer in the table; every row comes from the MHS feed (2026-11-16 on). That export's `Plant` column is still in the table but is not in v3, so it is NULL. `PO` (first 10 digits of `PO #`), `POLine` (`PO Line` without leading zeros, as `VARCHAR(5)` text matching `POLine` in PLMPreprocessorShared's PO tables; an `INT` before v1.1), since v1.1, `ShipTo` (`Ship-To` without leading zeros, kept as text) and, since v1.3, `SoldTo` (`Sold-To` without leading zeros) are added. Since v1.3 `Order Line #` is also stored without leading zeros (still text), as in Order Timing, so the two feeds join on `Sales Order #` + `Order Line #` = `Order #` + `Order Line`. Rows are never deleted, and a matched row is only updated (and its `update stamp` bumped) when a value changed, so re-loading a file is harmless. A missing column or a row without `Sales Order #` / `Order Line #` fails the run before anything is written. An extra column is only a warning in the `Error` column of the `SUCCESS` row. A line listed more than once isn't expected (not seen so far). Since v1.4 the first row in file order is kept and the rest dropped, and a warning naming the lines and the columns that differ goes to the `Error` column and is emailed, with the file attached, to `notification.warning_recipients` (dli2@montefiore.org). To load files already on disk (initial history, or an hour the schedule missed), stitch them in one pass with:

```powershell
python -m reports.medline_fillkill.backfill "I:\Procurement PMO\dli2\Medline FillKill\Raw"   # add --dry-run to parse only
```

Both tables are created automatically on first run if missing. Success emails are off in `prd` (`notification.success_recipients: []`); failures still email. If the newest mail is more than 90 minutes old (`email.max_mail_age_minutes`), Medline hasn't sent a new file. The run still loads the newest one, but its `SUCCESS` row carries a "Warning: no new file in N min" in the `Error` column. Each download is kept in `Medline FillKill\Raw` under its own stamped name. In the monthly maintenance window (days 3–10), files from before this month move to `Medline FillKill\Archived\<yyyy>\<mm>`, by the date in the file name (`maintenance.archive_by_month`).

One operational note for **Medline Daily Autosub**: Medline mails `Daily Autosub Management Report-<stamp>.xls` every day around 7:30 AM. (Earlier the time varied, and a fuller version was sometimes re-sent later the same day.) The task runs every day at 7:50 AM and 8:50 AM and loads each new export once:

- Before the day's first load, only mail received since midnight counts. If none has arrived yet, a run before `email.expected_by` (08:30) skips, so the 7:50 AM run waits for the 8:50 AM one; the 8:50 AM run fails and emails.
- After a `SUCCESS` for process `MEDAUTOSUB_D_DL` in `MedlineReport.ETLHealth` today, a run only loads mail received after that load started (a resend). If there is none, it skips with no email and no ETL-health row.
- The four side-by-side sub slots (AS1–AS4) are unpivoted into one row per (`PRIMARY ML #`, `AutoSub`) with `AutoSub Seq` 1–4. Empty slots (blank or `0`) are dropped, and `Report Date` comes from the footer's "Report Created" line. If a key repeats (Medline sometimes lists a primary twice), the first row in file order is kept and the rest are dropped with a NOTE in the log.
- Rows go to `SCSFileIngestor.MedlineAutoSub.MedlineAutosub` (identity `ID` primary key, unique on `PRIMARY ML #`, `AutoSub`, `Report Date`). The pairs go to `MedlineAutoSub.MedlineAutosubRelation` (primary key `PRIMARY ML #`, `AutoSub`), where `create stamp` is when a pair was first seen and `update stamp` is when its `PRIMARY PARENT` or `AutoSub Seq` last changed.

To load files already on disk, run `python -m reports.medline_autosub.backfill <folder>` (add `--dry-run` to parse only). A backfill writes no ETL-health row, so the day's scheduled run still loads the newest file.

One operational note for **Medline Order Timing**: Medline mails `MHS - ORDER DETAIL REPORT-<stamp>.xls` (subject "Insight Report : MHS - ORDER DETAIL REPORT", from `insight@medline.com`). Each file is a day-to-date snapshot with one row per order line: a later file the same day repeats the earlier lines plus the new ones, and the footer's single-day `Date Range` becomes `Report Date`. Each run downloads the newest file mailed in the last day and **replaces** that Report Date. In one transaction it truncates and reloads `SCSFileIngestor.MedlineOrderTiming.medlineordertiming_stg`, deletes that day's rows from `MedlineOrderTiming.MedlineOrderTiming`, and inserts staging in their place. The first file of a new day starts a new Report Date and leaves earlier days alone.

- The primary key is (`Report Date`, `Order #`, `Order Line`). `load stamp` is when the row's file was loaded. Reloading a file is harmless, and a file with no lines empties its day. The replace follows the footer's date, not the file name, so each hourly file's new stamp doesn't matter; the name is kept in `source file`.
- Every download stays in `dli2\Medline OrderTiming\Raw` under its own stamped name, so the raw files keep each day's hour-by-hour history that the table doesn't. In the monthly maintenance window (days 3–10), files from before this month move to `Medline OrderTiming\Archived\<yyyy>\<mm>`, by the date in the file name. Nothing in `Archived` is purged. The run log is in `Medline OrderTiming\Log`. (Until 2026-11-17 this folder was `Medline FillKill\OrderTiming`; Daily Autosub's moved the same day from `Medline FillKill\Autosub` to `dli2\Medline Autosub`.)
- Source column names are kept as-is, including Medline's typos (`EDI Date Re`, `EDI Data Recv Time`, and `Mins  to Order Create` with two spaces). `PO` (first 10 digits of `PO#`), `POLine` (`PO Line #` without leading zeros, `VARCHAR(5)`), `ShipTo` (`Ship-To #` without leading zeros) and, since v1.1, `SoldTo` (`Sold-To #` without leading zeros) are added with the same rule as Fill-Kill. Since v1.1 `Order Line` is stored without leading zeros (`000010` → `10`, still text), matching Fill-Kill's `Order Line #`. The two tables join on `PO` + `POLine`, on `ShipTo` or `SoldTo`, or on `Order #` + `Order Line` = `Sales Order #` + `Order Line #`, and `PO` + `POLine` also join to PLMPreprocessorShared's PO tables.
- Once a line ships, Medline lists it once per lot shipped (since 2026-11-17 afternoon). Those rows repeat every column except `Lot` and `Expiration`, and the quantities are the line's, not the lot's. Since v1.2 such a line is loaded as one row: `Lot` lists its lots joined with ` | ` (earliest expiration first, so `VARCHAR(255)`) and `Expiration` is the earliest. Every lot also goes to `MedlineOrderTiming.MedlineLot`, one row per lot with `Order #`, `Order Line`, `Lot Seq` (1 = earliest expiration), `Lot`, `Expiration`, `Order Create Date`, `Manufacturer`, `Mfr Item #`, `Medline Item #` and `Item Description`. Single-lot lines are included. That table is staged in `medlinelot_stg` and upserted on (`Order #`, `Order Line`, `Lot Seq`), never deleted, with `create stamp` / `update stamp`.
- Medline sometimes creates a line's SAP delivery doc twice (first seen 2026-12-10), and the file then lists the line once per doc. Those rows repeat every column except `SAP Delv Doc #`, `SAP Delv Doc Create Date` / `Time` (and `Lot` / `Expiration`). Since v1.3 only the latest doc's rows are kept (by create date, then time, then doc #). The earlier doc's rows are dropped, with a NOTE in the log.
- The run fails before writing if a column is missing, or if a line is missing `Order #` / `Order Line` or repeats them with anything other than `Lot` / `Expiration` / the SAP delivery doc columns differing. An extra column isn't loaded and is only a warning in the `Error` column of the `SUCCESS` row (since v1.2, as for Fill-Kill). If the file's `# of Order Lines` total disagrees with the lines read, the run still loads, logs `Warning: <file> file line <total>, <read> line were read` in the `Error` column of the `SUCCESS` row, and emails it, with the file attached, to `notification.warning_recipients` (dli2@montefiore.org). A mismatch in the PO, order or bad-line totals, a day that shrinks, or a newest mail more than 90 minutes old (`email.max_mail_age_minutes`, as for Fill-Kill), is only a warning in the `Error` column, without an email.

To load files already on disk, run `python -m reports.medline_ordertiming.backfill <folder>` (add `--dry-run` to parse only). It loads only the fullest file of each Report Date, because file-name stamps use a 12-hour clock and can't order a day's files.

One operational note for **Medline PBO**: since v1.9 each run also persists Medline's suggested substitutes. The file's distinct (`Medline Item`, `Customer Prefered Sub`, `Substitute Material Number`) rows, for lines where at least one sub column is filled, are staged into `SCSFileIngestor.MedlinePBO.medlinesubcollection_stg` and upserted into `MedlinePBO.MedlineSubCollection` on that key (an empty sub column is stored as `''`). A database error here fails the run before the report is built. To reload past files, run `python -m reports.medline_pbo.backfill_subs` (defaults to the Raw folder, files dated 2026-08-13 on; `--since` and `--dry-run` are available). Since v1.11 the report also reads the Daily Autosub tables, matched on `Medline Item` = `PRIMARY ML #`. `AutoSub` is the item's `AutoSub Seq` 1 pair in `MedlineAutoSub.MedlineAutosubRelation`; if there are several, the one on the latest daily report is used. `MIOH (AutoSub)` is that pair's MIOH on today's report in `MedlineAutoSub.MedlineAutosub`, and is blank when today's report does not list the pair. Both Autosub runs (7:50 AM and 8:50 AM) come before the 10:30 AM PBO run. If neither loads today's file (late mail or a failure), `MIOH (AutoSub)` is left blank and the log shows a WARNING; `AutoSub` still comes from the relation table.

Since v1.12 **Medline PBO** also reads Medline's `3PL Item Inventory-<stamp>.xls` (subject "Insight Report : 3PL Item Inventory AUTOMATED", from `insight@medline.com`, Tue/Thu; settings under `three_pl` in the config). Each run uses the newest such file from the last 6 days and saves it to `Raw\3PL`. The file's `Order UM` is put in SUOM terms first (`PAK`→`PK`, `BAG`→`BG`, `ROL`→`RL`, `BOT`→`BO`, `PAA`→`PR`, `KAR`→`CT`; two-letter codes unchanged; the mapping is `three_pl.uom_map` in the config). `OH Qty` is then totalled per `Manufacturer Item Number` + UOM and joined on the report's `Manufacturer Item` + `SUOM`, giving `3PL OH Qty`, `3PL Item Description` (from the key's row with the most on hand) and `3PL Report Date` (the file footer's date). Unmatched rows leave all three blank. The 3PL file is optional. With no file in the window the run still succeeds, the columns are blank, and a warning is written to the `Error` column of its `SUCCESS` row in `MedlineReport.ETLHealth`. Any other `Order UM` is logged the same way (`Warning: UOM 'XXX' seen on 3PL file`), and several warnings are joined with `; `. The success email names the 3PL file used. The first two copies arrived at 1:45 PM on Tue 2026-11-10 (after the 10:30 AM PBO run) and at 7:37 AM on Thu 2026-11-12 (before it). When the day's file is late, the run uses the previous one, and `3PL Report Date` shows which.

**Item matching (Medline PBO since v1.13, Medline Allocation since v1.10).** Both reports turn Medline's item number (PBO `Medline Item`, Allocation `Material #`) into the Montefiore `Item` with the same lookup, `MEDLINE_ITEM_XREF` in `src/queries.py`. It collects every Medline vendor item from `infor.item_location_stg` at IMDCSTRM and IPYCSTRM, from active `infor.MDM_VENDORITEM` rows, and from Itemmast `infor.CONTRACTLINE` rows. When one vendor item points to several Items, the first source wins, in the order IMDCSTRM, IPYCSTRM, `MDM_VENDORITEM`, `CONTRACTLINE`, then the most recent `update stamp`. So `SGE9717H` is Item 111302, which IMDCSTRM stocks under that number, not 114358 from a newer `MDM_VENDORITEM` JIT tote row. Inventory is then joined on `Item`, totalled over IMDCSTRM + IPYCSTRM, and `Matched IMDC + IPYC` says whether that Item is stocked there. So a Medline number other than the one IMDCSTRM stocks still matches, e.g. the JIT tote number `H-T5LFHH` matches Item 103038, which IMDCSTRM stocks as `H-T5LF`. Until PBO v1.12, PBO matched only on the IMDCSTRM / IPYCSTRM `VendorItem`. Allocation used `CONTRACTLINE` alone and repeated a row when a vendor item had several Items.

In the same versions, both reports read inventory (item set-up, `AvailableQty`, `OnOrderQty`) and `Inventory Data As Of` from `PLMPreprocessorShared.infor.item_location_stg`, which holds only the latest snapshot, one row per Location + Item. Before, they read `infor.ITEM_LOCATION`, which keeps every snapshot. Because the Active / Discontinued filter ran before the latest row was picked, an item that had since become inactive or discontinued showed its last active snapshot, sometimes years old. If the staging read comes back empty (mid-reload or a failed load), the run fails instead of reporting every item as Not Matched.

One operational note for **Medline Allocation**: Medline's export only covers allocation weeks whose *start* date falls in the month the file was generated for. On runs whose week started in the previous month (e.g. 2026-09-02, week of 2026-08-31) the report also downloads Medline's companion `Product Allocation Report Previous Month-<stamp>.xls` mail and stacks it under the current-month file, otherwise the week in progress would be missing and the report would come out empty. On those days the run needs **both** mails in the inbox; if the previous-month one is absent the run fails with a message saying so.

Shared code lives in `src/` (config, secrets, logging, email/Graph, database, the Excel styler, and the run harness). Each report's own steps live in `reports/<report>/`. The original prototyping notebooks are kept (reference only) under `notebook/`. Everything below uses the PBO report as the example; the Allocation report works identically — just swap in its entry script, config, and `.bat`.

## What This Script Does

When `main.py --report medline_pbo` runs, it:

1. Reads settings from its config (`reports/medline_pbo/config.yaml`).
2. Reads secrets from `.env`.
3. Decrypts the Microsoft Graph client secret using the passphrase stored in Windows.
4. Downloads the latest Medline file from email.
5. Processes the report.
6. Saves the output file.
7. Sends a success or failure email.

## Files You Need

Make sure these files are present in the same folder:

1. `main.py` (the single entry point; run with `--report medline_pbo` or `--report medline_allocation`)
2. `first_time_setup.py`
3. `reports/medline_pbo/config.yaml` and `reports/medline_allocation/config.yaml`
4. `.env`
5. `requirements.txt`
6. The `src` folder (shared code) and the `reports` folder (per-report code)

## 1. First-Time Setup on a New Machine

Do this once per Windows user account.

### Step 1: Open PowerShell in the project folder

Example:

```powershell
cd "your_path_to_this_folder\A13-MedlinePBO"
```

### Step 2: Create and activate the virtual environment if needed

If `.venv` or `venv` already exists, you can skip to Step 3.

```powershell
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
```

or:

```powershell
py -3 -m venv venv
.\venv\Scripts\Activate.ps1
```

If PowerShell blocks the activate script, run this once in that PowerShell window:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
```

Then run:

```powershell
.\.venv\Scripts\Activate.ps1
```

or:

```powershell
.\venv\Scripts\Activate.ps1
```

### Step 3: Install Python packages

```powershell
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

### Step 4: Run the first-time setup helper

```powershell
python first_time_setup.py
```

What it does:

1. Prompts for the shared passphrase.
2. Saves that passphrase into a persistent Windows user environment variable called `PBO_SECRET_PASSPHRASE`.
3. Offers to convert raw `CLIENT_SECRET` values in `.env` into encrypted `CLIENT_SECRET_HASHED` values.

Important:

1. Use the same passphrase on every machine that will run this pipeline.
2. Store the passphrase somewhere secure outside the code folder.
3. After setup completes, close PowerShell and open a new one before running the pipeline normally.

### Step 5: Test the pipeline

Open a new PowerShell window, go back to the project folder, activate the virtual environment, and run:

```powershell
cd "your_path_to_this_folder\A13-MedlinePBO"
.\.venv\Scripts\Activate.ps1
python main.py --report medline_pbo
```

or:

```powershell
cd "your_path_to_this_folder\A13-MedlinePBO"
.\venv\Scripts\Activate.ps1
python main.py --report medline_pbo
```

If setup was correct, the pipeline will start normally.

If you see a message saying the secret passphrase is missing, run:

```powershell
python first_time_setup.py
```

## 2. Subsequent Runs

After the first setup, normal daily use is simple.

### Manual run

Preferred option:

```powershell
cd "your_path_to_this_folder\A13-MedlinePBO"
.\run_medline_pbo.bat --test   # emails go to notification.test_recipients only
.\run_medline_pbo.bat --prd    # emails go to the full recipient lists
```

Running the batch file with no argument is the same as `--test`: the default is always test mode, so production emails require an explicit `--prd`. An unrecognized argument makes the batch file exit with an error instead of running.

This batch file always targets the project's own `.venv\Scripts\python.exe`, `main.py`, and its `config.yaml` by absolute path derived from the batch file location, so it does not depend on the caller's working directory.

Direct Python option:

```powershell
cd "your_path_to_this_folder\A13-MedlinePBO"
.\.venv\Scripts\Activate.ps1
python main.py --report medline_pbo              # test mode (default)
python main.py --report medline_pbo --mode prd   # production recipients
```

or:

```powershell
cd "your_path_to_this_folder\A13-MedlinePBO"
.\venv\Scripts\Activate.ps1
python main.py --report medline_pbo
```

You do not need to enter the passphrase again unless the Windows user profile changes or the passphrase needs to be replaced.

### If the client secret changes in the future

If someone updates `.env` with a new raw `CLIENT_SECRET` or `CLIENT_SECRET_FUTURE`, run:

```powershell
python first_time_setup.py
```

or:

```powershell
python encrypt_env.py --hash-secrets-only
```

That will convert the raw values back into encrypted `*_HASHED` values.

## 3. Windows Task Scheduler Setup

Use Task Scheduler if you want Windows to run the pipeline automatically.

Important rule:

The scheduled task must run under the same Windows user account that completed `python first_time_setup.py`, or it must have the same `PBO_SECRET_PASSPHRASE` environment variable configured for the account that runs the task.

### Quick setup with the script (Autosub, Order Timing, Fill-Kill)

`setup_task_scheduler.ps1` in the project folder creates the three data-load tasks with the schedules listed at the top of this README. It does not touch PBO or Allocation, which are set up by hand as described in the steps below. Open PowerShell **as administrator** (right-click PowerShell > Run as administrator), go to the project folder and run it. If PowerShell isn't elevated, the script stops before changing anything; only `-WhatIf` runs without admin.

```powershell
cd "your_path_to_this_folder\A13-MedlinePBO"
powershell -ExecutionPolicy Bypass -File .\setup_task_scheduler.ps1 -WhatIf   # show what it would do
powershell -ExecutionPolicy Bypass -File .\setup_task_scheduler.ps1           # create all three
powershell -ExecutionPolicy Bypass -File .\setup_task_scheduler.ps1 -Report ordertiming,fillkill
Start-ScheduledTask -TaskName "Medline Order Timing Hourly"                   # try one now
```

- It asks which account the tasks run as, and for its password, and sets each task to **run whether the user is logged on or not**. The password is needed because the runs read the network share and SQL Server as that user. The account must be the one that ran `first_time_setup.py`. The prompt starts with the account PowerShell runs as; if the admin session uses a separate admin account, change the user name, and the script warns that it can't check that account's passphrase.
- If registering fails, the message names the likely causes: a wrong password, or an account without the "Log on as a batch job" right.
- `-LoggedOnOnly` skips the password and admin; the tasks then run only while that user is logged on (the development PC).
- Each task runs `run_medline_<report>.bat --prd` from the folder the script is in. The launchers use `venv\Scripts\python.exe` and fall back to `.venv\`.
- A task with the same name is replaced, so the script can be run again after a schedule change. `-Remove` deletes the selected tasks.
- Start times are local clock times and stay put across daylight-saving changes. `-Start report=HH:mm` moves a task's start; it then repeats hourly until the usual end, 11:59 PM (Autosub 9:00 AM).
- If a second machine also runs these loads, give it other minutes so the two never use the same staging table at once. The development PC runs Order Timing and Fill-Kill 7 minutes after the server: `-Report ordertiming,fillkill -Start ordertiming=06:35,fillkill=06:37 -LoggedOnOnly`.

### Step 1: Confirm manual run works first

Before scheduling anything, confirm this works in PowerShell:

```powershell
cd "your_path_to_this_folder\A13-MedlinePBO"
.\.venv\Scripts\Activate.ps1
python main.py --report medline_pbo
```

or:

```powershell
cd "your_path_to_this_folder\A13-MedlinePBO"
.\venv\Scripts\Activate.ps1
python main.py --report medline_pbo
```

If this manual run fails, do not create the scheduled task yet.

### Step 2: Open Task Scheduler

1. Press Start.
2. Search for `Task Scheduler`.
3. Open it.

### Step 3: Create a new task

1. Click `Create Task...`
2. Give it a name such as `Medline PBO Pipeline`
3. Choose `Run whether user is logged on or not` if needed
4. Choose the correct Windows user account

### Step 4: Add a trigger

Examples:

1. Daily at 11:30 AM
2. Tuesday and Thursday at 11:30 AM (this will be the setting for this PBO Report)
3. After server startup

### Step 5: Add the action

Preferred setup:

Program/script:

```text
your_path_to_this_folder\A13-MedlinePBO\run_medline_pbo.bat
```

Add arguments:

```text
--prd
```

Use `--prd` for the production task (emails the full recipient lists). Use `--test` — or leave the field blank — for a test task that only emails `notification.test_recipients` from the report's `config.yaml`. The default is test mode, so a task with a blank or mistyped argument can never email the full distribution list.

Start in:

```text
(optional) your_path_to_this_folder\A13-MedlinePBO
```

This is the safest option because the batch file builds absolute paths to `.venv\Scripts\python.exe`, `main.py`, and its `config.yaml` from its own folder.

Direct Python setup if you do not want to use the batch file:

Program/script:

```text
your_path_to_this_folder\A13-MedlinePBO\.venv\Scripts\python.exe
```

Add arguments:

```text
"your_path_to_this_folder\A13-MedlinePBO\main.py" --report medline_pbo --config "your_path_to_this_folder\A13-MedlinePBO\reports\medline_pbo\config.yaml"
```

Start in:

```text
your_path_to_this_folder\A13-MedlinePBO
```

### Step 6: Save the task and test it

1. Save the task.
2. Right-click the task.
3. Click `Run`.
4. Confirm that the expected output file is created and emails are sent.

### If the scheduled task fails

Check these items first:

1. The task is using the correct Windows user account.
2. That user already ran `python first_time_setup.py`.
3. The Python path in the task points to `.venv\Scripts\python.exe` or `venv\Scripts\python.exe`, whichever exists on that server.
4. The `Start in` folder is the project folder.
5. All required file paths in `config.yaml` are valid on that server.
6. The service account or user account has access to the email account, folders, output location, and database.

## Common Commands

### Run setup

```powershell
python first_time_setup.py
```

### Run the pipeline

```powershell
python main.py --report medline_pbo
```

### Re-encrypt `.env` secrets if they were updated

```powershell
python encrypt_env.py --hash-secrets-only
```

## Notes for the Manager or Server Owner

1. Do not put the passphrase inside `.env` or `config.yaml`.
2. Keep the passphrase separate from the code.
3. If moving the script to another Windows account, run `python first_time_setup.py` again under that account.
4. If you change the passphrase, you must re-encrypt the secrets in `.env` afterward.
5. The pipeline has a 15-minute timeout. If it runs longer than that, it is terminated and logged as `TIMEOUT`.

## Debugging the Passphrase Setup

If the passphrase appears to be missing even after setup, check it in this order.

### Step 1: Check whether the current PowerShell session can see it

```powershell
$env:PBO_SECRET_PASSPHRASE
```

### Step 2: Check whether Python can see it

```powershell
python -c "import os; print(repr(os.getenv('PBO_SECRET_PASSPHRASE')))"
```

### Step 3: Check whether Windows saved it for the user account

```powershell
[Environment]::GetEnvironmentVariable("PBO_SECRET_PASSPHRASE", "User")
```

How to read the results:

1. If Step 3 shows a value, but Step 1 is blank, the variable was saved correctly but the current terminal did not inherit it.
2. In that case, close VS Code fully or close that PowerShell window, then open a brand new PowerShell window and test again.
3. If Step 3 is blank, run `python first_time_setup.py` again because the value was not persisted.
4. If Steps 1, 2, and 3 all show a value, but `python main.py --report medline_pbo` still fails, the stored passphrase likely does not match the encrypted values in `.env`.

### Quick temporary test for the current PowerShell window

If you know the correct passphrase, you can set it only for the current shell and test immediately:

```powershell
$env:PBO_SECRET_PASSPHRASE = "your-real-passphrase"
python main.py --report medline_pbo
```

### Timeout behavior

If the pipeline gets stuck and runs longer than 15 minutes:

1. The worker process is terminated.
2. The existing console output remains in the log file.
3. A timeout message is appended to the end of that log.
4. ETL health is written with status `TIMEOUT`.