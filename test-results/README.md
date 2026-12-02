# Test results

Saved output of the unit test suite (`python -m pytest -v`) at the commit that
added this folder: 22 tests, all passing.

- `pytest-output.txt`: the console output, one line per test.
- `junit.xml`: the same run as JUnit XML, readable by CI tools and IDEs.

CI produces fresh copies on every push and pull request: open the workflow run
in the Actions tab to see the summary, or download the `test-results` artifact.
To refresh the files here, run:

```bash
mkdir -p test-results
python -m pytest -v --junitxml=test-results/junit.xml | tee test-results/pytest-output.txt
```
