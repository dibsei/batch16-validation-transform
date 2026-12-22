# Batch 16 Python Task 7

This project validates, cleans and transforms incoming pharmacy
order files before loading approved records into PostgreSQL.

## Features

- Minimum file-size validation
- Header-only schema validation
- Corrupt-file rejection
- Text and casing standardization
- Mixed-date parsing
- Rebate default handling
- Duplicate order removal
- Invalid-row quarantine
- Cancelled-order filtering
- Gross and net revenue calculation
- Transactional PostgreSQL loading
- Source-row reconciliation
- Safe file archiving
- Terminal and disk logging

## Run

```powershell
python src\validate_clean_transform.py
```

## Expected results

- Source rows: 7
- Database rows: 3
- Quarantine rows: 2
- Duplicate rows: 1
- Cancelled rows: 1
- Gross revenue: 19600.00
- Net revenue: 18460.00
