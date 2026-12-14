# projects-erdera

MOLGENIS implementation for ERDERA

## Getting started

### Expressions

For the MOLGENIS-RD3 implementation for ERDERA, the expressions are located in at `./src/js/*`. Files are named using the following format: `<table>_<column>_<expressionType>`. Expressions are also documented within the scripts an overview is generated ([docs/expressions/README.md](./docs/expressions/README.md)). Expressions also have unit tests to ensure the functions work as expected (these are run in isolation from the EMX2 instance).

```cli
# run unit tests
yarn test


# build and lint docs
yarn docs
```

### Python tests

Functional tests for the Python scripts in `./erdera/` are in `./tests/python/`. These tests run a script as a whole against a fake MOLGENIS server, so they do not need a MOLGENIS instance or credentials.

```cli
# install the test dependencies (in a virtual environment)
pip install -r tests/python/requirements.txt

# run the Python tests
yarn test:python
```

Python files are formatted with [autopep8](https://pypi.org/project/autopep8/). The settings are in `pyproject.toml`. VS Code uses them through the autopep8 extension of the workspace. Without VS Code:

```cli
pip install autopep8
python -m autopep8 --in-place <file>
```

### ERDERA-RD3 Management

Scripts for managing the ERDERA-RD3 instances are stored in the `./erdera/`. Many of these scripts require credentials to retrieve or import data. Create a `.env` file in the project root and create the following variables.

```sh
MOLGENIS_HOST=...
MOLGENIS_HOST_TOKEN=...
MOLGENIS_HOST_SCHEMA=...
```
