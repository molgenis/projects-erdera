"""Functional tests for erdera/mapping/GPAP/mapping_cnag_experiments_to_rd3.py

The script is run as a whole against a fake MOLGENIS server. The tests describe
the current behaviour, so that later changes to the script are deliberate.
"""
import logging

import pandas as pd
import pytest

SCRIPT = 'erdera/mapping/GPAP/mapping_cnag_experiments_to_rd3.py'

STAGING = 'Staging Area Gpap'
MAPPINGS = 'Ontology mappings'
ONTOLOGIES = 'CatalogueOntologies'
TARGET = 'erdera'
SOURCE_PREFIX = 'datamanagement_service/api/experimentsview/'

ONLY_FIRST_FREEZE = pytest.mark.xfail(
    strict=True, reason='the script keeps only the first freeze of a list of subprojects')


def experiment(experiment_id: str, participant: str, **values) -> dict:
    """One record of the GPAP staging area 'Experiments' table.

    All fields have a default value, so a test only gives the fields it is about.
    The submitter ('Owner') has the GPAP format 'institute-PI'.

    :param experiment_id: the GPAP experiment ID
    :param participant: the GPAP participant ID
    :param values: fields that replace the default values, by GPAP field name
    :returns: the record
    """
    record = {
        'ExperimentID': experiment_id,
        'LocalExperimentID': f'local-{experiment_id}',
        'kit': 'Kit A',
        'project': 'ERDERA',
        'subproject': 'ERDERA_PF1',
        'Participant_ID': participant,
        'library_strategy': 'WES',
        'Sample_ID': f'sample-{experiment_id}',
        'library_source': 'GENOMIC',
        'tissue': 'Blood',
        'erns': 'ERN-RND',
        'Owner': 'umcg-avandeursen',
    }
    record.update(values)
    return record


DEFAULT_EXPERIMENTS = [
    experiment('E1', 'P1'),
    experiment('E2', 'P1', subproject='ERDERA_PF2', library_strategy='WGS',
               tissue='Skin', erns='ERN-ITHACA', Owner='radboudumc-examplepi', kit='Kit B'),
    experiment('E3', 'P2', project='Solve-RD', subproject='TOPFANA_03'),
]


def mappings(pairs: dict) -> pd.DataFrame:
    """A table of the 'Ontology mappings' schema.

    :param pairs: the GPAP value and the RD3 value that it maps to
    :returns: the table, with an 'incoming value' and a 'new value' column
    """
    return pd.DataFrame({'incoming value': list(pairs), 'new value': list(pairs.values())})


def seed(molgenis, experiments: list = None):
    """Fill the fake server with a small, consistent data set.

    The staging columns are of type 'string' in model/staging_area_gpap, which the
    pyclient returns with the pandas 'string' dtype.

    :param molgenis: the fake server
    :param experiments: the staging area experiments; the default is DEFAULT_EXPERIMENTS
    """
    molgenis.add_table(STAGING, 'Experiments',
                       pd.DataFrame(experiments or DEFAULT_EXPERIMENTS).astype('string'))

    molgenis.add_table(MAPPINGS, 'Tissue types', mappings({'Blood': 'Whole blood'}))
    molgenis.add_table(MAPPINGS, 'Erns', mappings({'ERN-RND': 'ERN RND', 'ERN-ITHACA': 'ERN ITHACA'}))
    molgenis.add_table(MAPPINGS, 'Experiment types', mappings({'WES': 'Whole exome sequencing'}))
    molgenis.add_table(MAPPINGS, 'Library source', mappings({'GENOMIC': 'Genomic'}))
    molgenis.add_table(MAPPINGS, 'Organisations', mappings({
        'umcg-avandeursen': 'UMCG',
        'radboudumc-examplepi': 'Radboudumc',
        'lumc-examplepi': 'LUMC',
    }))

    molgenis.add_table(ONTOLOGIES, 'Organisations', pd.DataFrame({
        'name': ['umcg-avandeursen', 'UMCG', 'lumc-examplepi'],
        'parent': ['UMCG', None, 'Old parent of LUMC'],
    }))

    molgenis.add_table(TARGET, 'Collections', pd.DataFrame({
        'id': ['ERDERA', 'Solve-RD', 'ERDERA_PF1'],
        'name': ['ERDERA', 'Solve-RD', 'ERDERA_PF1'],
        'type': ['Registry', 'Registry', 'Registry'],
    }))

    molgenis.add_table(TARGET, 'Individuals', pd.DataFrame({
        'id': ['P1', 'P2', 'P3'],
        'gender at birth': ['female', 'male', 'female'],
        'submitter': [None, None, 'amc-examplepi'],
        'affiliated networks': [None, None, 'ERN Z'],
        'included in resources': [None, None, 'Collection Z'],
    }))


def rows(data: pd.DataFrame, key: str = 'id') -> list:
    """The uploaded records sorted by key, with missing values as None.

    :param data: the uploaded records
    :param key: the column to sort on
    :returns: the records as a list of dictionaries
    """
    data = data.sort_values(key).astype(object)
    return data.where(data.notna(), None).to_dict('records')


@pytest.fixture
def run_mapping(molgenis, run_script):
    """A function that fills the fake server, runs the script, and returns the server."""
    def seed_and_run(experiments: list = None):
        """:param experiments: the staging area experiments; the default is DEFAULT_EXPERIMENTS"""
        seed(molgenis, experiments)
        run_script(SCRIPT)
        return molgenis
    return seed_and_run


def test_connects_with_host_and_token_from_environment(run_mapping):
    """The script connects to the server and with the token that the environment gives."""
    molgenis = run_mapping()

    assert molgenis.clients
    assert {client.url for client in molgenis.clients} == {'https://molgenis.test/'}
    assert {client.token for client in molgenis.clients} == {'test-token'}


def test_uploads_to_target_schema_in_dependency_order(run_mapping):
    """Tables are uploaded in this order, so that a reference points to a record that exists."""
    molgenis = run_mapping()

    target_tables = [upload.table for upload in molgenis.uploads if upload.schema == TARGET]
    assert target_tables == [
        'Collections', 'Samples srDNA', 'Collections', 'Individuals', 'Experiments srDNA']


def test_uploads_samples_with_mapped_ontology_terms(run_mapping):
    """Each experiment becomes a sample, with GPAP values mapped to RD3 ontology terms."""
    samples = run_mapping().upload_to(TARGET, 'Samples srDNA')

    assert list(samples.columns) == [
        'tissue type', 'Sample_ID', 'individuals', 'id', 'affiliated networks', 'submitter',
        'included in resources']
    assert rows(samples) == [
        {'tissue type': 'Whole blood', 'Sample_ID': 'sample-E1', 'individuals': 'P1', 'id': 'E1',
         'affiliated networks': 'ERN RND', 'submitter': 'umcg-avandeursen',
         'included in resources': 'ERDERA,ERDERA_PF1'},
        {'tissue type': None, 'Sample_ID': 'sample-E2', 'individuals': 'P1', 'id': 'E2',
         'affiliated networks': 'ERN ITHACA', 'submitter': 'radboudumc-examplepi',
         'included in resources': 'ERDERA,ERDERA_PF2'},
        {'tissue type': 'Whole blood', 'Sample_ID': 'sample-E3', 'individuals': 'P2', 'id': 'E3',
         'affiliated networks': 'ERN RND', 'submitter': 'umcg-avandeursen',
         'included in resources': 'Solve-RD'},
    ]


def test_uploads_experiments(run_mapping):
    """Each GPAP experiment becomes an srDNA experiment, with all its columns."""
    experiments = run_mapping().upload_to(TARGET, 'Experiments srDNA')

    assert list(experiments.columns) == [
        'id', 'alternate ids', 'target enrichment kit', 'individuals', 'library strategy',
        'sample', 'library source', 'submitter', 'affiliated networks',
        'included in resources', 'local experiment id']
    assert rows(experiments) == [
        {'id': 'E1', 'alternate ids': 'local-E1', 'target enrichment kit': 'Kit A',
         'individuals': 'P1', 'library strategy': 'Whole exome sequencing', 'sample': 'E1',
         'library source': 'Genomic', 'submitter': 'umcg-avandeursen',
         'affiliated networks': 'ERN RND',
         'included in resources': 'ERDERA,ERDERA_PF1', 'local experiment id': 'E1'},
        {'id': 'E2', 'alternate ids': 'local-E2', 'target enrichment kit': 'Kit B',
         'individuals': 'P1', 'library strategy': None, 'sample': 'E2',
         'library source': 'Genomic', 'submitter': 'radboudumc-examplepi',
         'affiliated networks': 'ERN ITHACA',
         'included in resources': 'ERDERA,ERDERA_PF2', 'local experiment id': 'E2'},
        {'id': 'E3', 'alternate ids': 'local-E3', 'target enrichment kit': 'Kit A',
         'individuals': 'P2', 'library strategy': 'Whole exome sequencing', 'sample': 'E3',
         'library source': 'Genomic', 'submitter': 'umcg-avandeursen',
         'affiliated networks': 'ERN RND',
         'included in resources': 'Solve-RD', 'local experiment id': 'E3'},
    ]


def test_sets_submitter_networks_and_resources_per_experiment(run_mapping):
    """An experiment gets the values of its own sample, not the combined values of its individual."""
    experiments = run_mapping([
        experiment('E1', 'P1', subproject='ERDERA_PF1'),
        experiment('E2', 'P1', subproject='ERDERA_PF2', erns='ERN-ITHACA',
                   Owner='radboudumc-examplepi'),
    ]).upload_to(TARGET, 'Experiments srDNA')

    values = experiments[['id', 'submitter', 'affiliated networks', 'included in resources']]
    assert rows(values) == [
        {'id': 'E1', 'submitter': 'umcg-avandeursen', 'affiliated networks': 'ERN RND',
         'included in resources': 'ERDERA,ERDERA_PF1'},
        {'id': 'E2', 'submitter': 'radboudumc-examplepi', 'affiliated networks': 'ERN ITHACA',
         'included in resources': 'ERDERA,ERDERA_PF2'},
    ]


@pytest.mark.parametrize('project, subproject, expected', [
    ('ERDERA', 'ERDERA_PF1', 'ERDERA,ERDERA_PF1'),
    ('ERDERA', 'ERDERA_PF1_batch2', 'ERDERA,ERDERA_PF1'),
    ('ERDERA', 'ERDERA_PF2', 'ERDERA,ERDERA_PF2'),
    ('ERDERA', 'ERDERA_PF3', 'ERDERA,ERDERA_PF3'),
    ('Solve-RD', 'TOPFANA_01', 'Solve-RD'),
    ('Solve-RD', 'TOPFANA_02', 'Solve-RD'),
    ('Solve-RD', 'TOPFANA_03', 'Solve-RD'),
    ('Solve-RD', 'TOPFANA_04', 'Solve-RD'),
    ('Solve-RD ERDERA', 'ERDERA_PF2', 'Solve-RD,ERDERA,ERDERA_PF2'),
    ('ERDERA', 'OTHER_SUBPROJECT', 'ERDERA'),
    ('ERDERA', None, 'ERDERA'),
    ('OTHER_PROJECT', None, ''),
])
def test_maps_project_and_subproject_to_included_in_resources(
        run_mapping, project, subproject, expected):
    """The GPAP project and the freeze in the subproject become the resources of a sample and experiment."""
    molgenis = run_mapping([experiment('E1', 'P1', project=project, subproject=subproject)])

    for table in ('Samples srDNA', 'Experiments srDNA'):
        uploaded = molgenis.upload_to(TARGET, table)
        assert uploaded['included in resources'].tolist() == [expected], table


@pytest.mark.parametrize('subproject, expected', [
    ('ERDERA_PF2,ERDERA_PF2', 'ERDERA,ERDERA_PF2'),
    ('TOPFANA_01,ERDERA_PF2', 'ERDERA,ERDERA_PF2'),
    pytest.param('ERDERA_PF1,ERDERA_PF2', 'ERDERA,ERDERA_PF1,ERDERA_PF2', marks=ONLY_FIRST_FREEZE),
])
def test_maps_list_of_subprojects_to_included_in_resources(run_mapping, subproject, expected):
    """A subproject can be a comma-separated list. Each freeze in it is included once."""
    molgenis = run_mapping([experiment('E1', 'P1', subproject=subproject)])

    for table in ('Samples srDNA', 'Experiments srDNA'):
        uploaded = molgenis.upload_to(TARGET, table)
        assert uploaded['included in resources'].tolist() == [expected], table


def test_logs_subprojects_that_are_not_a_freeze(run_mapping, caplog):
    """Subprojects without a freeze are logged once, so that they can be checked."""
    caplog.set_level(logging.INFO)

    run_mapping([
        experiment('E1', 'P1', subproject='ERDERA_PF1'),
        experiment('E2', 'P1', subproject='TOPFANA_01'),
        experiment('E3', 'P2', subproject='TOPFANA_01'),
        experiment('E4', 'P2', subproject=None),
    ])

    assert ("Found subproject not matching the ERDERA freeze format: ['TOPFANA_01']"
            in caplog.messages)


def test_adds_freezes_from_the_data_that_are_not_collections_yet(run_mapping):
    """A new freeze in the data is added as a collection before the samples refer to it."""
    molgenis = run_mapping([
        experiment('E1', 'P1', subproject='ERDERA_PF1'),
        experiment('E2', 'P1', subproject='ERDERA_PF3'),
        experiment('E3', 'P2', subproject='ERDERA_PF3_batch2'),
    ])

    new_freezes = molgenis.uploads_to(TARGET, 'Collections')[0]
    assert rows(new_freezes) == [
        {'name': 'ERDERA_PF3', 'id': 'ERDERA_PF3', 'type': 'Registry',
         'description': 'Data freeze 3'},
    ]


def test_adds_no_freezes_when_all_freezes_are_collections(run_mapping):
    """Freezes that are already a collection are not added again."""
    molgenis = run_mapping([experiment('E1', 'P1', subproject='ERDERA_PF1')])

    assert len(molgenis.uploads_to(TARGET, 'Collections')) == 1


def test_adds_projects_and_first_freezes_as_collections(run_mapping):
    """The ERDERA and Solve-RD projects and the first two freezes are always added as collections."""
    collections = run_mapping().uploads_to(TARGET, 'Collections')[-1]

    assert rows(collections) == [
        {'id': 'ERDERA', 'name': 'ERDERA',
         'description': 'European Rare Diseases Research Alliance', 'type': 'Registry'},
        {'id': 'ERDERA_PF1', 'name': 'ERDERA_PF1', 'description': 'Data freeze 1', 'type': 'Registry'},
        {'id': 'ERDERA_PF2', 'name': 'ERDERA_PF2', 'description': 'Data freeze 2', 'type': 'Registry'},
        {'id': 'Solve-RD', 'name': 'Solve-RD',
         'description': 'Solving the Unsolved Rare Diseases', 'type': 'Registry'},
    ]


def test_sets_submitter_networks_and_resources_on_all_individuals(run_mapping):
    """Individuals get the combined values of their experiments. Other individuals lose their values."""
    individuals = run_mapping().upload_to(TARGET, 'Individuals')

    assert rows(individuals) == [
        {'id': 'P1', 'gender at birth': 'female',
         'submitter': 'umcg-avandeursen,radboudumc-examplepi',
         'affiliated networks': 'ERN RND,ERN ITHACA',
         'included in resources': 'ERDERA,ERDERA_PF1,ERDERA_PF2'},
        {'id': 'P2', 'gender at birth': 'male', 'submitter': 'umcg-avandeursen',
         'affiliated networks': 'ERN RND', 'included in resources': 'Solve-RD'},
        {'id': 'P3', 'gender at birth': 'female', 'submitter': None,
         'affiliated networks': None, 'included in resources': None},
    ]


def test_combines_values_of_individuals_without_duplicates_or_empty_values(run_mapping):
    """Values that several experiments of an individual share, or that are empty, are not repeated."""
    individuals = run_mapping([
        experiment('E1', 'P1', subproject='ERDERA_PF1'),
        experiment('E2', 'P1', subproject='ERDERA_PF1'),
        experiment('E3', 'P1', project='OTHER_PROJECT', subproject=None, erns=None),
    ]).upload_to(TARGET, 'Individuals')

    assert rows(individuals)[0] == {
        'id': 'P1', 'gender at birth': 'female', 'submitter': 'umcg-avandeursen',
        'affiliated networks': 'ERN RND', 'included in resources': 'ERDERA,ERDERA_PF1'}


@ONLY_FIRST_FREEZE
def test_combines_lists_of_subprojects_of_individuals(run_mapping):
    """Each freeze in the subproject lists of the experiments of an individual is included once."""
    individuals = run_mapping([
        experiment('E1', 'P1', subproject='ERDERA_PF1,ERDERA_PF2'),
        experiment('E2', 'P1', subproject='ERDERA_PF1'),
    ]).upload_to(TARGET, 'Individuals')

    assert rows(individuals)[0]['included in resources'] == 'ERDERA,ERDERA_PF1,ERDERA_PF2'


def test_reports_unmatched_ontology_values(run_mapping):
    """GPAP values without an RD3 term are added to the ontology mappings, with their GPAP field."""
    molgenis = run_mapping()

    assert rows(molgenis.upload_to(MAPPINGS, 'Tissue types'), 'incoming value') == [
        {'incoming value': 'Skin', 'source': f'{SOURCE_PREFIX}tissue'}]
    assert rows(molgenis.upload_to(MAPPINGS, 'Experiment types'), 'incoming value') == [
        {'incoming value': 'WGS', 'source': f'{SOURCE_PREFIX}library_strategy'}]


def test_reports_nothing_when_all_ontology_values_match(run_mapping):
    """No values are added to the ontology mappings when all GPAP values have an RD3 term."""
    molgenis = run_mapping()

    for table in ('Erns', 'Library source'):
        uploads = molgenis.uploads_to(MAPPINGS, table)
        assert all(data.empty for data in uploads), table


def test_adds_new_submitters_and_updates_parents_of_organisations(run_mapping):
    """New submitters become organisations, and organisations get the parent from the mappings."""
    organisations = run_mapping().upload_to(ONTOLOGIES, 'Organisations')

    assert rows(organisations, 'name') == [
        {'name': 'lumc-examplepi', 'parent': 'LUMC'},
        {'name': 'radboudumc-examplepi', 'parent': 'Radboudumc'},
    ]


def test_adds_new_submitters_to_organisation_mappings(run_mapping):
    """New submitters are added to the organisation mappings, with their parent."""
    organisation_mappings = run_mapping().upload_to(MAPPINGS, 'Organisations')

    assert rows(organisation_mappings, 'incoming value') == [
        {'incoming value': 'radboudumc-examplepi', 'new value': 'Radboudumc', 'source': 'Owner'}]
