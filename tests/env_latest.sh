
rm -rf .venv 
rm uv.lock
#rm .python-version
uv venv --python python3.15
uv sync --extra dev --editable --upgrade
