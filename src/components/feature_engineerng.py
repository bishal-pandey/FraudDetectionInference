import joblib
import numpy as np
import pandas as pd
from src.config import *
from src.models.loader import LoadModel

class DataTransformer:
    """Class to handle data transformation and feature engineering."""
    def __init__(self):
        self.ordinal_encode_cols = ['merchant', 'job','state','city']
        self.onehot_cols = ['category', 'age_group']
        self.num_cols = ['amt', 'distance_km','trans_week_day','trans_month','trans_hour','time_from_last_trans','rolling_avg_amt',	'trans_freq_1hr']        
        self.load_preprocessor_obj = joblib.load(r'src\models\preprocessor.pkl')

    def haversine(self, lat1, lon1, lat2, lon2):
        """"Calculate the distance between user and merchant using longitude and latitude."""
        R = 6371  # Earth radius in km
        lat1 = np.radians(pd.to_numeric(lat1))
        lon1 = np.radians(pd.to_numeric(lon1))
        lat2 = np.radians(pd.to_numeric(lat2))
        lon2 = np.radians(pd.to_numeric(lon2))
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        a = np.sin(dlat/2)**2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon/2)**2
        c = 2 * np.arcsin(np.sqrt(a))

        return R * c
    
    def transaction_features(self, df):
        """Create new features from the trans_date_trans_time (transaction date and time) column."""
        df['trans_date_trans_time'] = pd.to_datetime(df['trans_date_trans_time'])
        df['trans_week_day'] = df['trans_date_trans_time'].dt.dayofweek
        df['trans_month'] = df['trans_date_trans_time'].dt.month
        df['trans_hour'] = df['trans_date_trans_time'].dt.hour
        df['time_from_last_trans']=df.groupby('cc_num')['trans_date_trans_time'].diff().dt.total_seconds().fillna(0)
        df = df.set_index('trans_date_trans_time')
        df['trans_freq_1hr'] = df.groupby('cc_num')['amt'].rolling('1h').count().reset_index(level=0, drop=True) 
        df = df.reset_index()

        return df

    def transaction_amount(self, df):
        """Create new features from the amt (transaction amount) column."""
        df['amt'] = pd.to_numeric(df['amt'], errors='coerce')
        df['rolling_avg_amt']=df.groupby('cc_num')['amt'].rolling(5, min_periods=1).mean().reset_index(0, drop=True)
        return df
    
    def distance_feature(self, df):
        """Create a new feature for the distance between user and merchant."""
        df['distance_km'] = self.haversine(df['lat'],df['long'],df['merch_lat'], df['merch_long'])
        return df
    
    def age_features(self, df):
        """Create new features from the dob (date of birth) column."""
        age = pd.to_datetime(df['trans_date_trans_time'])-pd.to_datetime(df['dob'],format='%Y-%m-%d')
        df['age'] = age.dt.days//365
        df['age_group'] = pd.cut(df['age'], bins=[0,20,40,60,110])
        return df
    
    def _remove_unused_columns(self, df):
        """Remove columns that are not needed for modeling."""
        df = df.drop(columns = ['cc_num','trans_date_trans_time','gender'
                      ,'lat','long','merch_lat','merch_long','age','dob', "user_email"])
        return df
    
    def transform_test(self, test_df, lookback_df=None):
        """
        Called on test data.
        lookback_df = last N days of train — used as read-only contextfor rolling windows, never evaluated.
        """

        if lookback_df is not None:
            lookback_df['is_lookback'] = True
            test_df['is_lookback'] = False
            combined = pd.concat([lookback_df, test_df], ignore_index=True)
            combined = self.transaction_features(combined)
            combined = self.transaction_amount(combined)
            combined = self.distance_feature(combined)
            combined = self.age_features(combined)
            combined = self._remove_unused_columns(combined)
            df = combined[combined['is_lookback']==False].drop('is_lookback',
                                                                axis=1).reset_index(drop=True)
        else:
            df = self.transaction_features(test_df)
            df = self.transaction_amount(df)
            df = self.distance_feature(df)
            df = self.age_features(df)
            df = self._remove_unused_columns(df)

        #load the preprocessor object from mlflow model registry and transform the data
        x_df = self.load_preprocessor_obj.transform(df)
        return x_df
    