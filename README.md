# d3b-flywheel-routine-empty-containers

This script can be run to delete empty subject, session, and acquisition containers that were created more than 24 hours ago.

To run (a dry run by default: it only logs what it would delete):

```bash
pip3 install -r requirements.txt
python3 fw_delete_empty_containers_DataView.py               # dry run
python3 fw_delete_empty_containers_DataView.py --no-dry-run  # really delete
```

The scheduled run is the Jenkinsfile (weekdays, `--no-dry-run`). The GitHub Actions workflow is manual only, runs from `main`, and needs approval from the `production` environment; its `dry_run` input defaults to on.

Operation depends on one environment variable:

| Environment Key | Description |
|-----------------|-------------|
| FLYWHEEL_API_TOKEN | Your API token for Flywheel. It looks like `chop.flywheel.io:<random_alphanum>`.<br> D3b has a gsuite service account for this `flywheel@d3b.center`. |

Requires corresponding user to have appropriate Flywheel user privileges.
