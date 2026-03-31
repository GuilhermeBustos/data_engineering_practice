import glob
import json
import pandas as pd


def main():
    files = glob.glob("data/**/*.json", recursive=True)
    for file in files:
        with open(file) as f:
            data = json.load(f)
            print("JSON data: ", data)

        df = pd.json_normalize(data)

        csv_path = file.replace(".json", ".csv")
        print("CSV path: ", csv_path)
        df.to_csv(csv_path, index=False)

        test_df = pd.read_csv(csv_path)
        print("Dataframe from generated CSV file: ", test_df)


if __name__ == "__main__":
    main()
