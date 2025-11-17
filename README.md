# earthquakes
The repository is used to store Python code for API data ingestion from earthquake API
GCP Project ID: nifty-seat-478309-q5
Dataset: earthquake_data
Raw Table: earthquakes_raw
Modeled Table: daily_quakes_by_magnituted

*** Steps to Execute the Pipeline Locally ***
1) Download and isntall Google Cloud SDK in the same directory where the downloaded python file is stored
2) Open the IDE terminal and run the following command: "gcloud auth application-default login".
3) The above command will open a browser window where you will be prompted to add your username and password for the GCP project.
4) Once completed the IDE will be authorised to authenticate to GCP.
5) Select the parameters based on which the data will be retrieved, by updating the varriables from row 16 to 21.
6) Change the value on row 26 as True if you want to only upload new data (Data more recent then the latest already existing in the raw table).
   Select False if you need to refresh historical data but also need to add recent data.
8) Execute the code.

*** Incremental vs Merge approach ****
Incremental - The code will fetch the lasst data date from the GCP earthquakes_raw table and will only upload data which is after this date.
Merge - The code will fetch the data between Start and End date and will upload based on matching key which is the "ID". If a record with the same "ID" already exist it will not be duplicated or updated, but if a record doesn't exist it will be added. 
