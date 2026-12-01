@echo off
echo Installing pre-commit...
pip install pre-commit

echo Installing pre-commit hooks...
pre-commit install

echo Running pre-commit checks on all files...
pre-commit run --all-files

echo Done!
pause
