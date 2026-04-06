import pandas as pd
import dagshub
import os
import joblib
import sklearn
import mlflow
from mlflow.artifacts import download_artifacts
from src.config import *
from src.logger import logging

class LoadModel:
    def __init__(self):
        dagshub.init(repo_owner=DAGHUB_REPO_OWNER, repo_name=DAGHUB_REPO_NAME)
        mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
        mlflow.set_experiment(MLFLOW_EXPERIMENT_NAME)
        self.client = mlflow.tracking.MlflowClient()

    def load_model(self):
        '''load the model form the MLflow model registry'''
        try:
            logging.info("Loading model from MLflow model registry...")

            model_url = f'models:/{MLFLOW_MODEL_NAME}/Production'
            model = mlflow.sklearn.load_model(model_url)
            joblib.dump(model, r'src\models\fraud_xgboost_model.pkl')
            
            logging.info("Model loaded and save successfully to src\models\fraud_xgboost_model.pkl")
            return model
        
        except Exception as e:
            raise Exception(f"Error loading model: {e}")
    

    def load_preprocessor(self):
        '''Loads preprocessor by looking up the specific run of the Production Model'''
        try:
            logging.info("Loading preprocessor belonging to the Production model...")
            
            # 1. Ask the registry for the Production model version details
            latest_versions = self.client.get_latest_versions(MLFLOW_MODEL_NAME, stages=['Production'])
            
            if not latest_versions:
                raise Exception(f"No Production version found for model {MLFLOW_MODEL_NAME}")
                
            # 2. Extract the exact Run ID that trained that specific model
            prod_version = latest_versions[0]
            originating_run_id = prod_version.run_id
            
            # 3. Pull the preprocessor folder from that specific run's artifacts
            logging.info("Downloading preprocessor artifacts from")
            # local_dir = download_artifacts(
            #     run_id=originating_run_id,
            #     artifact_path="preprocessor"
            # )
            local_dir = f'models:/Preprocessor/latest'
            # 4. Reconstruct the object and save it
            preprocessor = mlflow.sklearn.load_model(local_dir) 
            joblib.dump(preprocessor, 'src\\models\\preprocessor.pkl')
            logging.info(f"Preprocessor artifacts downloaded and save to: src/model/preprocessor.pkl")
            return preprocessor
            
        except Exception as e:
            raise Exception(f"Error loading preprocessor: {e}")
    