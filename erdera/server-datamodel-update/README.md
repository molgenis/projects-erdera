# Server (emx2) and 'ERDERA' datamodel update

Production server: erdera.molgeniscloud.org

## Objective

Whenever there is a model change in the template PATIENT_REGISTRY we need to:
- Update the Production server with awx.molgeniscloud.org
- Start the update script on the Production server
    - Download schemas: `erdera`, `Staging area ids`, `Staging Area <SUBMITTER>`
    - Delete `Staging Area <SUBMITTER>`
    - Delete `Staging area ids`
    - Delete `erdera`
    - Adjust downloaded schemas with the template PATIENT_REGISTRY_STAGING (if needed)
    - Adjust downloaded schema with the template PATIENT_REGISTRY_ID_BANK (if needed)
    - Adjust downloaded schema with the template PATIENT_REGISTRY (if needed)
    - Create schema `erdera` with the updated template PATIENT_REGISTRY
    - Load adjusted schema `erdera`
        - If this fails, remove schema `erdera`, load all the original downloaded schemas, exit
    - Create schema `Staging area ids` with the updated template PATIENT_REGISTRY_ID_BANK
    - Load adjusted schema `Staging area ids`
        - If this fails, remove schema `erdera` and `Staging area ids`, load all the original downloaded schemas, exit
    - For each schema of submitters
        - Create schema `Staging area <SUBMITTER>` with the updated template PATIENT_REGISTRY_STAGING
        - Load adjusted schema `Staging Area <SUBMITTER>`
            - If this fails, remove schema `erdera`, `Staging area ids`, `Staging Area <SUBMITTER>`, load all the original downloaded schemas, exit
    

## Schemas

| label                    | description                                                                  | template                 | depends on schema                             | update |
|--------------------------|------------------------------------------------------------------------------|--------------------------|-----------------------------------------------|--------|
| CatalogueOntologies      |                                                                              |                          | *PATIENT_REGISTRY*                            | false  |
| erdera                   | ERDERA production database (emx2 version; created on DD/MM/YYYY)             | PATIENT_REGISTRY         | CatalogueOntologies                           | true   |
| erdera-public            | Database for the public pages                                                |                          |                                               | false  |
| Staging area ids         | Central ID generator for staging areas (emx2 version; created on DD/MM/YYYY) | PATIENT_REGISTRY_ID_BANK |                                               | true   |
| Staging Area <SUBMITTER> | Data submission portal for <SUBMITTER> (emx2 version; created on DD/MM/YYYY) | PATIENT_REGISTRY_STAGING | CatalogueOntologies, erdera, Staging area ids | true   |
| Staging Area Gpap        | Staging area for GPAP Phenostore API                                         |                          | Jobs                                          | false  |
| Staging Area Ega         | Staging area for data from EGA Metadata API                                  |                          | Jobs                                          | false  |
| Jobs                     | Overview of jobs run in other schemas (staging areas, RD3, etc.)             |                          |                                               | false  |
| Ontology mappings        | Database to manage the ontology mappings between GPAP and RD3                |                          | CatalogueOntologies                           | false  |
| Quality Control          |                                                                              |                          | CatalogueOntologies                           | false  |
| reports                  | SQL Reports                                                                  |                          |                                               | false  |
| User management          | Database for managing ERDERA RD3 access                                      |                          | CatalogueOntologies                           | false  |
| assets                   |                                                                              |                          |                                               | false  |
| cms                      |                                                                              |                          |                                               | false  |



## Schema of submitters, Staging Area <SUBMITTER>

- Staging Area CCRI
- Staging Area CHU Dijon
- Staging Area Erasmus MC
- Staging Area ISCIII
- Staging Area LUMC
- Staging Area REUH
- Staging Area SRUMC
- Staging Area TUM
- Staging Area UGENT
- Staging Area UMCG
- Staging Area UT
- Staging Area UTARTU
- Staging Area UZLU
- Staging Area VHIR
- Staging Area VIB
- Staging Area VULSK