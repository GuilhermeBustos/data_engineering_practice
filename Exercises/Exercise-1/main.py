import requests
import os
import zipfile
from concurrent.futures import ThreadPoolExecutor
import shutil

download_uris = [
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2018_Q4.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q1.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q2.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q3.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2019_Q4.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2020_Q1.zip",
    "https://divvy-tripdata.s3.amazonaws.com/Divvy_Trips_2220_Q1.zip",
]

def download_extract_files(uri):
    try:
        file_content = requests.get(uri)
        file_content.raise_for_status()

        filename = uri.split('/')[-1]
        output_path = os.path.join('downloads', filename)
        with open(output_path, 'wb') as f:
            f.write(file_content.content)
            
        with zipfile.ZipFile(output_path) as z:
            z.extractall('downloads')
        os.remove(output_path)

    except Exception as e:
        print(f'Unable to download the file: {e}')


def main():
    if not os.path.exists('downloads'):
        os.makedirs('downloads')
    with ThreadPoolExecutor(max_workers=7) as executor:
        executor.map(download_extract_files, download_uris)
    
    shutil.rmtree(os.path.join('downloads', '__MACOSX'), ignore_errors=True)

if __name__ == "__main__":
    main()
