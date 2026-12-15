"""
Script to publish data from staging areas to a the ERDERA production database.

## For deployment

1. Copy the contents of this script into the script editor UI
2. Make sure you add (uncomment) the job paramater on line 134 (job="${jobId}")
3. Copy the following requirements into the 'dependencies' field
4. Save and run

### Dependencies

pandas
python-dotenv
molgenis-emx2-pyclient
"""
import asyncio
from dotenv import load_dotenv
import logging
import os
from pathlib import Path
import shutil
import zipfile

import pandas as pd

from molgenis_emx2_pyclient import Client

load_dotenv()

SERVER_URL = 'http://localhost:8080/'
TOKEN = os.environ.get("MOLGENIS_TOKEN")
OUTPUT_FILE = os.environ.get("OUTPUT_FILE")
ID_BANK = 'Staging area ids'

if os.environ.get('MOLGENIS_HOST'):
    SERVER_URL = os.environ['MOLGENIS_HOST']

TARGET = 'erdera' # production db

# Set up the logger
logging.basicConfig(level='INFO', filename=OUTPUT_FILE)
logging.getLogger("requests").setLevel(logging.WARNING)
logging.getLogger("urllib3").setLevel(logging.WARNING)
logging.getLogger("Molgenis EMX2 Pyclient").setLevel(logging.WARNING)
log = logging.getLogger('publisher')

async def publish(staging_area: str, client: Client):
    """
    Simple program to publish data from a staging area to the 'erdera' production db.

    Downloads the content of the staging area in ZIP format.
    Unpacks the ZIP file, iterates over its tables.
    Removes molgenis-related and empty tables.
    Leave only the non-draft records.
    Combines the results in a ZIP.
    Uploads the ZIP to the erdera db.
    """
    # Export staging area data
    await client.export(schema=staging_area, filename=str(Path(__file__).parent / "source.zip"))
    zf = zipfile.ZipFile(Path(__file__).parent / "source.zip", 'r') # read the zipped archive
    # create new folder (if not exists) to extract the zipped data to
    data_directory = Path(__file__).parent / "data"
    if not os.path.exists(data_directory):
        os.makedirs(data_directory)
    # extract all data into a folder
    zf.extractall(path=data_directory)

    has_data = False

    sample_identifiers = pd.DataFrame(columns=['id'])
    experiment_identifiers = pd.DataFrame(columns=['id'])
    for file in Path(data_directory).iterdir():
        # do not migrate
        if file.name in ["molgenis.csv", "molgenis_members.csv", "molgenis_settings.csv"]:
            os.remove(file)
            continue
        # read the data
        data = pd.read_csv(file)
        if len(data) == 0: # empty (no data  to migrate)
            os.remove(file)
            continue

        # if there is no data in the staging area, the next steps can be skipped
        has_data = True

        # save the automatically created IDs 
        if file.name in ['Samples lrGS.csv', 'Samples RNA.csv', 'Samples OGM.csv']:
            sample_identifiers = pd.concat([sample_identifiers, 
                                            data[['id']]])
        elif file.name in ['Experiments lrGS.csv', 'Experiments RNA.csv', 'Experiments OGM.csv']:
            experiment_identifiers = pd.concat([experiment_identifiers,
                                                data[['id']]])
        
        # check if there is any draft data
        if data['mg_draft'].any():
            log.warning(f'There are draft entries in {file.stem} of staging area {staging_area}. No data is migrated.')
            return # if this is the case, the data won't be migrated

    if not has_data:
        log.info('No data to migrate for %s', staging_area)
        return
    
    # zip the folder and upload to the target database
    shutil.make_archive(f'{data_directory.parent}/data', 'zip', data_directory)

    # Upload zip to TARGET schema
    log.info('Migrating data from %s to the central RD3 database',
             staging_area)
    await client.upload_file(data_directory.parent / "data.zip", schema=TARGET)

    # if a staging area is Non-EU, the data is not deleted from the staging area
    if staging_area.startswith('Non-EU'):
        return

    # delete the migrated records from the staging area by setting the mg_delete to true 
    for file in Path(data_directory).iterdir():
        data = pd.read_csv(file)
        data['mg_delete'] = True
        data.to_csv(data_directory / file, index=False)
    
    # zip the folder with the data to delete from the staging area
    shutil.make_archive(f'{data_directory.parent}/data', 'zip', data_directory)

    # upload zip to staging area to delete the records
    log.info(f'Deleting data from {[f.stem for f in data_directory.iterdir()]} of {staging_area}')
    await client.upload_file(f"{data_directory.parent}/data.zip", schema=staging_area)

    # reupload the automatically created IDs to the ID bank
    if not sample_identifiers.empty:
        client.save_table(schema=ID_BANK, table='Sample identifiers', data=sample_identifiers)
    if not experiment_identifiers.empty:
        client.save_table(schema=ID_BANK, table='Experiment identifiers', data=experiment_identifiers)

    # delete the data folder and its contents.
    shutil.rmtree(data_directory)
    # delete the archives
    os.remove(data_directory.parent / "data.zip")
    os.remove(data_directory.parent / "source.zip")
 
def get_staging_areas(client: Client):
    """
    Get the staging areas to migrate 
    """
    # get all schemas
    staging_areas = client.get(schema='erdera-public', 
                               table='Data providers', 
                               columns=['staging area'],
                               as_df=True)
    
    return list(staging_areas['staging area'].dropna())

def publish_all():
    """
    Publish all data from the staging areas to the production RD3 database
    """
    client = Client(url=SERVER_URL, token=TOKEN, job="${jobId}") # use when running the script on a server
    #client = Client(url=SERVER_URL, token=TOKEN) # use when running the script locally

    staging_areas = get_staging_areas(client)
    
    # loop through the staging areas
    for staging_area in staging_areas:
        print(f"Publishing {staging_area!r}.")
        try:
            asyncio.run(publish(staging_area=staging_area, client=client))
        except Exception as e:
            print("An error occurred.")
            log.error(e)
    client.session.close()

if __name__ == '__main__':
    publish_all()