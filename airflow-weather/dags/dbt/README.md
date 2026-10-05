# dbt-Snowflake Starter

## First time setup
1. Create a virtual environment: `python -m venv .venv`, then activate it
2. Install packages: `pip install -r requirements.txt`
3. Copy `profiles.yml.example` to `~/.dbt/profiles.yml` and fill in the real values
   (Windows: `C:\Users\<name>\.dbt\profiles.yml`)
4. Set the password as an environment variable:
   - PowerShell: `$env:SNOWFLAKE_PASSWORD="your-password"`
   - Mac/Linux: `export SNOWFLAKE_PASSWORD="your-password"`
5. Test the connection: `cd my_dbt_project`, then `dbt debug` (should show "All checks passed!")
6. Run the first model: `dbt run`

## Commands
- `dbt run` builds the models
- `dbt test` runs the tests
- `dbt build` runs models and tests together

## When cloning this starter for a new project
- Do NOT run `dbt init` again (it is a one-time step)
- Create `.venv` and run `pip install -r requirements.txt` (`.venv` is not stored in git)
- Create `~/.dbt/profiles.yml` manually (it is not stored in git)
- The profile name in `profiles.yml` must match `profile:` in `dbt_project.yml`
- Rename the folder and delete `hello_model.sql` before writing your own models

## Notes
- `requirements.txt` lists only the main packages (for example `dbt-snowflake==1.12.1`). Dependencies install automatically.
- If I install a new package, I add one line to `requirements.txt`
- Warehouse has `AUTO_SUSPEND = 60` so credits are not wasted

## Errors I faced
- (Write each error and its solution here)