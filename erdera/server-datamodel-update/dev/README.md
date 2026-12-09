nix-shell molgenis-emx2-13.195.0-all.nix --run 'java -jar $EMX2_JAR'
nix-shell molgenis-emx2-13.243.2-all.nix --run 'java -jar $EMX2_JAR'

uv run run_emx2_dual_instance.py --keep-running

# Server update steps

- [ ] Create test for each step below
- [ ] Login with token on both (test) instances
    - [ ] If token is missing fallback to admin login
- [ ] Download schemas `erdera`, `Staging area ids`, `Staging Area <SUBMITTER>` from `source`
- [ ] Delete `Staging Area <SUBMITTER>` from `target`
- [ ] Delete `Staging area ids` from `target`
- [ ] Delete `erdera` from `target`
- [ ] Adjust downloaded `source` schemas with the template PATIENT_REGISTRY_STAGING (if needed)
    - [ ] delete molgenis.csv
- [ ] Adjust downloaded `source` schema with the template PATIENT_REGISTRY_ID_BANK (if needed)
- [ ] Adjust downloaded `source` schema with the template PATIENT_REGISTRY (if needed)
- [ ] Create schema `erdera` with the updated template PATIENT_REGISTRY on `target`
    - [ ] Load adjusted schema `erdera` on `target`
        - [ ] If this fails, remove schema `erdera` from `target`, load all the original downloaded schemas, exit
- [ ] Create schema `Staging area ids` with the updated template PATIENT_REGISTRY_ID_BANK on `target`
    - [ ] Load adjusted schema `Staging area ids` on `target`
        - [ ] If this fails, remove schema `erdera` and `Staging area ids` from `target`, load all the original downloaded schemas, exit
    - [ ] For each schema of submitters
        - [ ] Create schema `Staging area <SUBMITTER>` on `target` with the updated template PATIENT_REGISTRY_STAGING
        - [ ] Load adjusted schema `Staging Area <SUBMITTER>` on `target`
            - [ ] If this fails, remove schema `erdera`, `Staging area ids`, `Staging Area <SUBMITTER>` from `target`, load all the original downloaded schemas, exit

# Utility scripts

Compare molgenis.csv of `source` and `target` templates to create diff