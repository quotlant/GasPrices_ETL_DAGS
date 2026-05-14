from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
import http.client
from sqlalchemy import create_engine
import json



def fetch_gasprices(kwargs): 
  

    conn = http.client.HTTPSConnection("api.collectapi.com")

    headers = {
        'content-type': "application/json",
        'authorization': "apikey 7C3FsZYRXvSlgPVWA08E2C:17H8WSzxCLEYx8EYj4uCOh"
        }

    conn.request("GET", "/gasPrice/stateUsaPrice?state=WA", headers=headers)

    res = conn.getresponse()
    data = res.read()

    decoded_data = data.decode("utf-8")
    decoded_data
    

#push raw data to xcom
    kwargs['ti'].xcom_push("raw_gasprices", value = decoded_data)
    
def transform_Gasprices(kwargs):
    raw_data = kwargs['ti'].xcom_pull(task_ids='fetching', key='raw_gasprices')
    pass

    #parsed data to be pushed to xcom
    parsed_data = json.loads(raw_data)
    
    #extract city level data
    cities_data = parsed_data ['result']['cities']
    
    #change it into a dataframe
    df = pd.DataFrame(cities_data)
    
    #dropping lowernbame column
    cities_df = cities_df.drop(['lowername'], axis = 1)
    
    #renaming name column to cities
    cities_df.rename(columns={'name':'cities'})
    
    #change the df to json(xcoms does not support dataframes but supports json)
   json_data = cities_df.to_json(orient='records')
    
    #push the transformed data to xcom
    kwargs['ti'].xcom_push(key = "transformed_data", value = json_data)
    

def load_Gasprices(**kwargs):
    data = kwargs['ti'].xcom_pull(task_ids='transforming', key='transformed_data')
    
    #change json data to dataframe
    df = pd.read_json(data, orient='records')
    
    engine = create_engine('postgresql://username:password@localhost:5432/mydatabase')
    
    df.to_sql('gas_prices', engine, if_exists='append', index=False)
    print("Gas prices stored in postgreSQL")
    
with DAG(
    
    

    ) as dag:
         
         fetch = PythonOperator(
             task_id = 'fetching',
             python_callable = fetch_gasprices,
             
         )
         
         transform = PythonOperator(
             task_id = 'transforming',
             python_callable = transform_Gasprices,
             
         )
         
         
         load = PythonOperator(
             task_id = 'loading',
             python_callable = load_Gasprices, 
         )
         
         
         fetch >> transform >> load
         
         
         
       

