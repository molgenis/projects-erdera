"""Mapping GPAP Variants data to RD3

## For deployment

1. Copy the contents of this script into the script editor UI
2. Copy the following requirements into the 'dependencies' field
3. Save and run

### Dependencies

numpy
pandas
python-dotenv
molgenis-emx2-pyclient

"""
import logging
import itertools
from os import environ
import ast

import pandas as pd
import numpy as np
from dotenv import load_dotenv

from molgenis_emx2_pyclient.client import Client

load_dotenv()

# set environment variables
MOLGENIS_HOST = 'http://localhost:8080/'
MOLGENIS_TOKEN = environ['MOLGENIS_TOKEN']
SCHEMA_GPAP_SOURCE = 'Staging Area Gpap'
SCHEMA_ONTOLOGY_MAPPINGS = 'Ontology mappings'
SCHEMA_ONTOLOGIES = 'CatalogueOntologies'
MOLGENIS_HOST_SCHEMA_TARGET = 'erdera'
SCHEMA_QUALITY_CONTROL = 'Quality Control'
OUTPUT_FILE = environ["OUTPUT_FILE"]

if environ.get('MOLGENIS_HOST'):
    MOLGENIS_HOST = environ['MOLGENIS_HOST']

# set logger
log = logging.getLogger("Staging Area Mapping Variants")
# write logs to an output file instead of to the screen
logging.basicConfig(level='INFO', filename=OUTPUT_FILE)
# set level of the logger of the requests library
logging.getLogger("requests").setLevel(logging.WARNING)
# set level of the logger of the urllib3 library
logging.getLogger("urllib3").setLevel(logging.WARNING)
# make sure warnings from the standard warning module are written to the log file
logging.captureWarnings(True)

def get_staging_area_regions():
    """Retrieve metadata from /<staging area>/Participants"""
    log.info('Retrieving required metadata')
    with Client(MOLGENIS_HOST, token=MOLGENIS_TOKEN) as client_ind:
        participants = client_ind.get(
            table='Participants',
            schema=SCHEMA_GPAP_SOURCE,
            as_df=True
        )

    # get the region field
    regions = participants[['regions', 'report_id']]

    regions = regions.dropna() # drop empty records

    # convert to list
    regions['regions'] = regions['regions'].apply(ast.literal_eval)
    regions = regions[regions['regions'].str.len()>0] # remove rows with empty list
    # explode the list to have each element as a row
    tmp = regions.explode('regions').reset_index(drop=True)
    result = pd.concat(
        [tmp.drop(columns='regions'),
        pd.json_normalize(tmp['regions'])],
        axis=1
    )

    # explode the list of variants to have each element as a row
    regions = result.explode('variants', ignore_index=True)
    regions = pd.concat(
        [
            regions.drop(columns='variants'),
            pd.json_normalize(regions['variants'])
        ],
        axis=1
    )

    return regions

def get_staging_area_genes():
    """Retrieve metadata from /<staging area>/Participants"""
    log.info('Retrieving required metadata')
    with Client(MOLGENIS_HOST, token=MOLGENIS_TOKEN) as client_ind:
        participants = client_ind.get(
            table='Participants',
            schema=SCHEMA_GPAP_SOURCE,
            as_df=True
        )

    # get the region field
    genes = participants[['genes', 'report_id']]

    genes = genes.dropna(ignore_index=True) # drop empty records

    # convert to list
    genes['genes'] = genes['genes'].apply(ast.literal_eval)
    genes = genes[genes['genes'].str.len()>0] # remove rows with empty list
    # explode the list to have each element as a row
    tmp = genes.explode('genes').reset_index(drop=True)
    result = pd.concat(
        [tmp.drop(columns='genes'),
        pd.json_normalize(tmp['genes'])],
        axis=1
    )

    # explode the list of variants to have each element as a row
    genes = result.explode('variants', ignore_index=True)
    genes = pd.concat(
        [
            genes.drop(columns='variants'),
            pd.json_normalize(genes['variants'])
        ],
        axis=1
    )

    #genes['start_pos'] = genes['start_pos'].astype('Int64')
    #genes['end_pos'] = genes['end_pos'].astype('Int64')

    genes['region'] = (
        genes[["chromosome", "start_pos", "end_pos"]]
        .astype(str)
        .fillna("")
        .agg(":".join, axis=1)
        .str.strip(":")
        )
    
    genes['region'] = (
        genes["chromosome"].fillna("").astype(str)
        + ":" +
        genes["start_pos"].astype('Int64').astype(str).replace('<NA>', '')
        + ":" +
        genes["end_pos"].astype('Int64').astype(str).replace('<NA>', '')
    ).str.strip(':')

    genes["id"] = (
        genes[["region", "sv_type"]]
        .fillna("")
        .agg("_".join, axis=1)
        .str.strip("_")
        )

    return genes

def match_genes(unique_genes: list, client: Client):
    """Match the GPAP genes to RD3 (HGNC)"""
    # get the RD3 genes ontology
    genes_rd3 = client.get(schema=SCHEMA_ONTOLOGIES, table='Genes', as_df = True)

    # get the GPAP ontology values that do not have a name and code match in RD3
    non_matches = set(unique_genes) - set(genes_rd3['name'])

    # check for which gpap cases have an ontology mapping
    molgenis = Client(
        MOLGENIS_HOST,
        schema=SCHEMA_ONTOLOGY_MAPPINGS,
        token=MOLGENIS_TOKEN
    )
    # get the ones that have a match 
    genes_mapped = molgenis.get(table='Genes', 
                                as_df=True)
    # get the non matches that are new (i.e., not yet in Ontology mappings db)
    non_matches_to_upload = [non_match for non_match in non_matches if non_match not in list(genes_mapped['incoming value'])]
    # get the ones that have an RD3 match
    genes_mapped = genes_mapped[genes_mapped['new value'].notna()]
    
    # create a dictionary of the GPAP value and the new value (RD3)
    mapping = dict(zip(genes_mapped['incoming value'], genes_mapped['new value']))

    unmatched_df = pd.DataFrame({'incoming value': list(non_matches_to_upload)})
    unmatched_df = unmatched_df[~unmatched_df['incoming value'].isin(mapping)]
    unmatched_df[
        'source'] = f'phenostore_service/api/participants_by_exp/genes/gene.name' # specific to genes/regions

    molgenis.save_table(table='Genes', data=unmatched_df)

    # get the non_matches without the ones with a mapping 
    non_matches = non_matches - mapping.keys()
    return non_matches, mapping

def process_values(value, non_matches, mapping):
    """If a value does not have a match to the RD3 ontology, 
    find it in the list of genes and remove it from this list, 
    add the missing value to the 'gene id other' field, so
    the information isn't lost."""
    if pd.isna(value):
        return value, None

    elems = value.split(",")

    unmatched = [e for e in elems if e in non_matches]
    processed = [
        mapping.get(e, e)
        for e in elems
        if e not in non_matches
    ]

    return ",".join(processed), ",".join(unmatched)

def build_import_variants(client: Client, regions: pd.DataFrame):
    # create subset of data required for the genomic variants table
    genomic_variants = regions[['sv_type', 'associated_genes', 'region', 'status', 'start_pos', 'chromosome', 'end_pos']].rename(columns={
                 'sv_type': 'variant type',
                 'associated_genes': 'gene id',
                 'region': 'chromosomal region',
                 'status': '',
                 'start_pos': 'start position',
                 'chromosome': 'chromosome',
                 'end_pos': 'stop position'
                 #'timestamp': ''
             })

    genomic_variants["id"] = (
        genomic_variants[["chromosomal region", "variant type"]]
        .fillna("")
        .agg("_".join, axis=1)
        .str.strip("_")
        )

    genomic_variants['start position'] = genomic_variants['start position'].astype('Int64')
    genomic_variants['stop position'] = genomic_variants['stop position'].astype('Int64')

    # map the genes
    # create a list of the gene IDs in the data (list of lists)
    associated_genes = list(genomic_variants['gene id'].dropna())
    # split the lists on a comma to get each gene separately. 
    associated_genes = [gene.split(',') for gene in associated_genes]
    # get the unique gene list
    unique_genes = list(itertools.chain.from_iterable(associated_genes))
    # get the matches (mappings) and the non-matches (missing in RD3 ontology)
    non_matches, mappings = match_genes(unique_genes=unique_genes, client=client)

    # place the gene ID that does not have a match to the RD3 ontology in the 'gene id other' field
    genomic_variants['gene id other'] = None
    genomic_variants[["gene id", "gene id other"]] = (
        genomic_variants["gene id"]
        .apply(lambda x: process_values(value=x, non_matches=non_matches, mapping=mappings))
        .apply(pd.Series)
    )
    
    client.save_table(table='Genomic variants', data=genomic_variants.drop_duplicates())

def build_import_variants_from_genes(client: Client, genes: pd.DataFrame):
    # create subset of data required for the genomic variants table
    genomic_variants = genes[['sv_type', 'gene.name', 
                              'status', 'alt', 'ref', 'cDNA', 'region', 
                              'start_pos', 'chromosome', 'end_pos', 
                              'nucleotide', 'protein', 'report_id', 'sample']].rename(columns={
                 'sv_type': 'variant type',
                 'gene.name': 'gene id',
                 'region': 'chromosomal region',
                 'status': '',
                 'start_pos': 'start position',
                 'chromosome': 'chromosome',
                 'end_pos': 'stop position',
                 'alt': 'alternate allele',
                 'ref': 'reference allele',
                 'nucleotide': 'genomic HGVS id',
                 'protein': 'protein HGVS ids'
                 #'timestamp': ''
             })

    # create the ID ("region gene ref>alt")
    part1 = genomic_variants[["sample", "chromosomal region", "gene id"]].apply(
        lambda x: " ".join(x.dropna().astype(str)),
        axis=1,
    ) # first part of region + gene

    part2 = genomic_variants[["reference allele", "alternate allele"]].apply(
        lambda x: ">".join(x.dropna().astype(str)),
        axis=1,
    ) # second part of ref>alt
    # both parts combined
    genomic_variants["id"] = (part1 + " " + part2).str.strip()

    genomic_variants['start position'] = genomic_variants['start position'].astype('Int64')
    genomic_variants['stop position'] = genomic_variants['stop position'].astype('Int64')

    # map the genes
    genes = genomic_variants['gene id'].dropna()
    # get the matches (mappings) and the non-matches (missing in RD3 ontology)
    non_matches, mappings = match_genes(unique_genes=genes, client=client)

    # place the gene ID that does not have a match to the RD3 ontology in the 'gene id other' field
    genomic_variants['gene id other'] = None
    genomic_variants[["gene id", "gene id other"]] = (
        genomic_variants["gene id"]
        .apply(lambda x: process_values(value=x, non_matches=non_matches, mapping=mappings))
        .apply(pd.Series)
    )

    # to do: check out duplicates
    client.save_table(table='Genomic variants', data=genomic_variants)

def build_import_var_analyses(client: Client, regions: pd.DataFrame):
    # create variant interpretation analyses
    var_int_ana = regions[['sample', 'report_id']].rename(columns={
        'sample': 'experiment',
        'report_id': 'individuals'
    })

    # upload and download
    client.save_table(table='Variant interpretation analyses', data=var_int_ana.drop_duplicates())
   
    with_IDs = client.get(table='Variant interpretation analyses', as_df=True)
    id_auto = dict(zip(with_IDs['individuals'], with_IDs['id']))

    return id_auto

def build_import_var_interpretations(client: Client, regions: pd.DataFrame, id_auto: dict):
    variant_interpretations = regions[['transcript', 'zygosity', 'inheritance', 'significance', 'status', 'region', 'sv_type', 'report_id']].rename(columns={
        #'significance': 'classification',
        'report_id': 'individual'
    })

    variant_interpretations['variant'] = (
         variant_interpretations[["region", "sv_type"]]
        .fillna("")
        .agg("_".join, axis=1)
        .str.strip("_")
        )
    
    variant_interpretations= variant_interpretations.drop(columns=['region', 'sv_type'])
    
    variant_interpretations['interpretation analysis'] = variant_interpretations['individual'].map(id_auto)

    # map inheritance
    inheritance_dict = {
        'Autosomal recessive': 'autosomal recessive inheritance',
        'Autosomal dominant': 'autosomal dominant inheritance',
        'X-linked recessive': 'X-linked recessive inheritance', 
        'X-linked dominant': 'X-linked dominant inheritance',
        'X-linked': 'X-linked inheritance'
    }

    variant_interpretations['inheritance'] = variant_interpretations['inheritance'].map(inheritance_dict)

    # map zygosity
    variant_interpretations['zygosity'] = variant_interpretations['zygosity'].str.lower()

    # to be discussed
    variant_interpretations = variant_interpretations.drop(columns=['status'])

    # upload and download for auto ID
    client.save_table(table='Variant interpretations', data=variant_interpretations)
    with_IDs = client.get(table='Variant interpretations', as_df=True)
    id_auto = dict(zip(with_IDs['individual'], with_IDs['id']))

    return id_auto

def build_import_var_discussions(client: Client, regions: pd.DataFrame, id_auto: dict):
    var_disc = regions[['report_id', 'significance', 'comments']].rename(columns={
        'significance': 'classification',
        'comments': 'summary'
    })

    var_disc['variant interpretation'] = var_disc['report_id'].map(id_auto)
    var_disc = var_disc.drop(columns=['report_id'])

    # map classification
    classification_dict = {
        'Uncertain significance': 'Variant of unknown significance',
        'Other': np.nan
    }
    var_disc['classification'] = var_disc['classification'].replace(classification_dict)

    client.save_table(table='Variant discussions', data=var_disc)

if __name__ == "__main__":

    regions = get_staging_area_regions()
    genes = get_staging_area_genes()

    db = Client(
        MOLGENIS_HOST,
        schema=MOLGENIS_HOST_SCHEMA_TARGET,
        token=MOLGENIS_TOKEN
    )

    build_import_variants(client=db, data=regions)
    id_auto = build_import_var_analyses(client=db, regions=regions)
    id_auto = build_import_var_interpretations(client=db, regions=regions, id_auto=id_auto)
    build_import_var_discussions(client=db, regions=regions, id_auto=id_auto)

# TODO: why are the variant interpretations analyses without a variant interpretation?