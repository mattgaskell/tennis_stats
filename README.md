### Tennis stats
dbt project for processing raw tennis data to feed into looker dashboard.

### Local setup

Install the BigQuery adapter in your Python environment:

```powershell
python -m pip install dbt-bigquery
gcloud auth application-default login
```

Configure `%USERPROFILE%\.dbt\profiles.yml` with a `tennis_dbt` profile and a `dev` target. Replace the project and dataset with your BigQuery development values.

```yaml
tennis_dbt:
  target: dev
  outputs:
    dev:
      type: bigquery
      method: oauth
      project: your-gcp-project
      dataset: your_dev_dataset
```

From the repository root, check the connection, install the project packages, and build the seeds and models in the development target:

```powershell
dbt debug --profiles-dir "$env:USERPROFILE\.dbt" --target dev
dbt deps
dbt build --target dev
```

### Production build

Configure the deployment job's `tennis_dbt` profile with a `prod` target whose BigQuery dataset is `tennis_data`. Run `dbt build --target prod` from that job.

| Target | Staging view and mart tables | Seed tables |
| --- | --- | --- |
| `dev` with dataset `tennis_data_dev` | `tennis_data_dev` | `tennis_data_dev_seeds` |
| `prod` with dataset `tennis_data` | `tennis_data` | `tennis_data_seeds` |

The seed `+schema: seeds` setting in [dbt_project.yml](dbt_project.yml) appends `_seeds` to the target dataset. The staging view uses dbt's `ref()` to resolve the seed tables for the selected target.

### Add a season

Add `seeds/atp_matches_YYYY.csv` with the same headers as the existing seeds. In [stg_matches.sql](models/staging/stg_matches.sql), update the exclusive upper bound in `range(1968, 2026)` to one more than the newest seed year. Include a file for every year in the range. Run `dbt build --target dev` to load the seed and rebuild and test the downstream models.

![Logo](images/tournaments.png)
![Logo](images/progression.png)
![Logo](images/top10.png)
