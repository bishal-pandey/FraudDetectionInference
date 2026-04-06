import pandas as pd
# from config import *
# from exception import CustomException
from src.components.feature_engineerng import DataTransformer
from src.components.preprocess import Preprocessing
from src.models.loader import LoadModel
import joblib

class PredictPipeline:
    def __init__(self):
        self.loader = LoadModel()
        self.loader.load_preprocessor()
        self.loader.load_model()
        self.feature_engineer = DataTransformer()
        self.data_preprocessor = Preprocessing()

        # self.preprocessor = self.loader.load_preprocessor()
        self.model =  joblib.load(r'src\models\fraud_xgboost_model.pkl')
        
    def predict(self, data):
        """Perform the prediction on given data"""
        try:
            # Step 1: Preprocess the data
            preprocess_df = self.data_preprocessor.transform_data(data)
            # Step 2: Feature engineering
            x_df = self.feature_engineer.transform_test(preprocess_df)
            # Step 3: Make predictions
            predictions = self.model.predict_proba(x_df)
            return predictions[:, 1]  #confidence score

        except Exception as e:
            # raise CustomException(e)
            raise Exception(e)


           
            
