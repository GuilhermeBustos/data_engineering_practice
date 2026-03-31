import psycopg2
import glob
import csv
import os


def main():
    host = "postgres"
    database = "postgres"
    user = "postgres"
    pas = "postgres"
    conn = psycopg2.connect(host=host, database=database, user=user, password=pas)
    
    tables_query = '''
    CREATE TABLE accounts (
        customer_id BIGINT PRIMARY KEY,
        first_name VARCHAR(200) NOT NULL,
        last_name VARCHAR(200) NOT NULL,
        address_1 TEXT NOT NULL,
        address_2 TEXT,
        city VARCHAR(80) NOT NULL,
        state VARCHAR(40) NOT NULL,
        zip_code INT NOT NULL,
        join_date DATE NOT NULL
    );

    CREATE TABLE products (
        product_id BIGINT PRIMARY KEY,
        product_code INT NOT NULL,
        product_description TEXT NOT NULL
    );


    CREATE TABLE transactions (
        transaction_id UUID PRIMARY KEY,
        transaction_date DATE NOT NULL,
        product_id BIGINT REFERENCES products (product_id),
        product_code INT NOT NULL,
        product_description TEXT,
        quantity INT NOT NULL,
        account_id BIGINT REFERENCES accounts (customer_id)
    )
    '''

    cur = conn.cursor()

    cur.execute(tables_query)
    
    order = {'accounts': 0, 'products': 1, 'transactions': 2}
    files = sorted(glob.glob('data/*.csv', recursive=True), key=lambda f: order[os.path.splitext(os.path.basename(f))[0]])

    for index, file in enumerate(files, 1):
        table_name = os.path.splitext(os.path.basename(file))[0]
        print(f'Inserting values into {table_name} ({index} of {len(files)})')

        with open(file) as f:
            reader = csv.reader(f)
            headers = next(reader)
            placeholders = ', '.join(['%s'] * len(headers))
            rows = [tuple(value.strip() for value in row) for row in reader]
            print(f'Values being inserted: {rows}, \nColumns: {headers} \n')
            cur.executemany(f'INSERT INTO {table_name} VALUES ({placeholders})', rows)
        

    conn.commit()
    conn.close()

if __name__ == "__main__":
    main()
