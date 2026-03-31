import requests
import gzip
import io

def main():
    response = requests.get('https://data.commoncrawl.org/crawl-data/CC-MAIN-2022-05/wet.paths.gz')
    file_obj = io.BytesIO(response.content)
    with gzip.open(file_obj, 'rt') as f:
        first_line = f.readline().strip()
        print(first_line)

    download_url = 'https://data.commoncrawl.org/' + first_line

    key_response = requests.get(download_url)
    key_file_obj = io.BytesIO(key_response.content)
    with gzip.open(key_file_obj, 'rt') as kf:
        for line in kf:
            print(line.strip())

if __name__ == "__main__":
    main()
