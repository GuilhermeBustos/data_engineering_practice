import requests
import pandas as pd
from bs4 import BeautifulSoup

def html_extractor(file):
    soup = BeautifulSoup(file.text, 'html.parser')
    table_data = soup.find_all('tr')
    raw_data = []
    for row in table_data:
        cells = row.find_all('td')
        if len(cells) > 0:
            raw_data.append({
                'filename': cells[0].text.strip(),
                'last_modified': cells[1].text.strip(),
                'size': cells[2].text.strip()
            })
    return raw_data

def main():
    file_url = 'https://www.ncei.noaa.gov/data/local-climatological-data/access/2021/'
    response = requests.get(file_url)
    
    df = pd.DataFrame(html_extractor(response))

    results = df[df['last_modified'] == '2024-01-19 15:26']
    target = results.loc[results['size'].idxmax()]
    filename = target['filename']

    download_url = file_url + filename
    
    try:
        dataframe_response = requests.get(download_url)
        dataframe_response.raise_for_status()

        with open('csv_target.csv', 'wb') as f:
            f.write(dataframe_response.content)
    except Exception as e:
        print(f'Unable to download the targeted file: {e}')

    targeted_df = pd.read_csv('csv_target.csv', sep=',')
    targeted_df['HourlyDryBulbTemperature'] = pd.to_numeric(targeted_df['HourlyDryBulbTemperature'], errors='coerce')

    max_value = targeted_df['HourlyDryBulbTemperature'].max()
    final_results = targeted_df[targeted_df['HourlyDryBulbTemperature'] == max_value]

    print(final_results)

if __name__ == "__main__":
    main()
