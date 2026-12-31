# One-command demo runner for MedFlow Lakehouse
$ErrorActionPreference = "Stop"

Write-Host "1/5 Generating synthetic batches..." -ForegroundColor Cyan
python data_generator/generate_sample_data.py --batch initial
python data_generator/generate_sample_data.py --batch incremental

Write-Host "`n2/5 Running initial Medallion pipeline..." -ForegroundColor Cyan
python local/run_local_pipeline.py --batch initial

Write-Host "`n3/5 Running incremental Medallion pipeline..." -ForegroundColor Cyan
python local/run_local_pipeline.py --batch incremental

Write-Host "`n4/5 Running automated unit & integration tests..." -ForegroundColor Cyan
python -m unittest discover -s tests -v

Write-Host "`n5/5 Building interactive Gold analytics dashboard..." -ForegroundColor Cyan
python local/build_dashboard.py

Write-Host "`nAll steps PASSED! Open local/medflow_dashboard.html in your browser." -ForegroundColor Green
